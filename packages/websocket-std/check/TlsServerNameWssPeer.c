/*
 * A loopback TLS RFC 6455 echo peer for the WebSocketStd TLS server-name override contract.
 *
 * The peer binds only 127.0.0.1 on an ephemeral port, prints `PORT <n>` followed by
 * `LISTENING`, and serves each accepted connection over TLS with the configured certificate and
 * key. On standard input it accepts two commands:
 *
 *   COUNT   print `ACCEPT_COUNT <n>`, `REQUEST_COUNT <m>`, `REQUEST_BYTES <b>`, and
 *           `COUNT_END`, then flush
 *   STOP    exit cleanly
 *
 * Every completed handshake prints `SNI <name|none>` and `ALPN <value|none>`. With
 * `--require-client --client-ca <pem>` the peer requires a TLS 1.3 client certificate issued by
 * that authority, prints `SUBJECT <rfc2253>` after a verified handshake, and prints `ALERT_SENT`
 * when the handshake is refused for a missing identity; a refused handshake otherwise prints
 * `HANDSHAKE_FAILED`.
 *
 * For every connection whose handshake completes and whose HTTP upgrade head arrives, the peer
 * prints `HEAD <hex>` with the exact received head, answers the RFC 6455 upgrade with a valid
 * `101`, and echoes text and binary data frames until the client's close frame, which it answers
 * before releasing the connection and printing `CLOSED`.
 *
 * Arguments:
 *   --cert <pem> --key <pem> [--require-client --client-ca <pem>]
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#define HEAD_CAP 65536u
#define WS_GUID "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

typedef struct {
  int fd;
  SSL *ssl;
} Conn;

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "wss-server-name peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "wss-server-name peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

static int send_all(Conn *conn, const void *data, size_t length) {
  const unsigned char *bytes = data;
  while (length > 0) {
    int sent = SSL_write(conn->ssl, bytes,
                         (int)(length > 16384 ? 16384 : length));
    if (sent <= 0)
      return -1;
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int read_exact(Conn *conn, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    int received = SSL_read(conn->ssl, buffer + used, (int)(length - used));
    if (received <= 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

static int read_request_head(Conn *conn, unsigned char *buffer, size_t capacity,
                             size_t *used_out) {
  size_t used = 0;
  while (used < capacity) {
    int received = SSL_read(conn->ssl, buffer + used, (int)(capacity - used));
    if (received <= 0)
      return -1;
    used += (size_t)received;
    if (used >= 4 && memcmp(buffer + used - 4, "\r\n\r\n", 4) == 0) {
      *used_out = used;
      return 0;
    }
  }
  return -1;
}

static void print_hex(const unsigned char *bytes, size_t length) {
  printf("HEAD ");
  for (size_t i = 0; i < length; i++)
    printf("%02x", bytes[i]);
  printf("\n");
  fflush(stdout);
}

static void report_session(SSL *ssl) {
  const char *sni = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
  printf("SNI %s\n", sni != NULL ? sni : "none");
  const unsigned char *protocol = NULL;
  unsigned protocol_length = 0;
  SSL_get0_alpn_selected(ssl, &protocol, &protocol_length);
  if (protocol != NULL && protocol_length > 0) {
    printf("ALPN %.*s\n", (int)protocol_length, (const char *)protocol);
  } else {
    printf("ALPN none\n");
  }
  fflush(stdout);
}

/* Keep a connection whose handshake the peer refused open while the client's side of the alert
   is readable, discarding client ciphertext until the client closes. */
static void hold_open(int fd) {
  unsigned char discard[16384];
  for (;;) {
    ssize_t received = recv(fd, discard, sizeof discard, 0);
    if (received > 0)
      continue;
    if (received == 0)
      return;
    if (errno == EINTR)
      continue;
    return;
  }
}

static void report_subject(SSL *ssl) {
  X509 *peer = SSL_get1_peer_certificate(ssl);
  if (peer == NULL) {
    printf("NO_SUBJECT\n");
    fflush(stdout);
    return;
  }
  X509_NAME *name = X509_get_subject_name(peer);
  BIO *bio = BIO_new(BIO_s_mem());
  if (name != NULL && bio != NULL &&
      X509_NAME_print_ex(bio, name, 0, XN_FLAG_RFC2253) >= 0) {
    char *data = NULL;
    long length = BIO_get_mem_data(bio, &data);
    if (length >= 0 && data != NULL) {
      printf("SUBJECT %.*s\n", (int)length, data);
      fflush(stdout);
    }
  } else {
    report_openssl("client subject");
  }
  BIO_free(bio);
  X509_free(peer);
}

static int field_value(const unsigned char *head, size_t length, const char *name,
                       char *out, size_t capacity) {
  size_t name_length = strlen(name);
  size_t start = 0;
  while (start < length) {
    size_t end = start;
    while (end < length && !(head[end] == '\r' && end + 1 < length && head[end + 1] == '\n'))
      end++;
    if (end == start)
      break;
    if (end - start > name_length && head[start + name_length] == ':' &&
        strncasecmp((const char *)head + start, name, name_length) == 0) {
      size_t value_start = start + name_length + 1;
      while (value_start < end && (head[value_start] == ' ' || head[value_start] == '\t'))
        value_start++;
      size_t value_end = end;
      while (value_end > value_start &&
             (head[value_end - 1] == ' ' || head[value_end - 1] == '\t'))
        value_end--;
      size_t value_length = value_end - value_start;
      if (value_length + 1 > capacity)
        value_length = capacity - 1;
      memcpy(out, head + value_start, value_length);
      out[value_length] = '\0';
      return 0;
    }
    start = end + 2;
  }
  return -1;
}

static int accept_key(const char *key, char *out, size_t capacity) {
  char material[512];
  int written = snprintf(material, sizeof(material), "%s%s", key, WS_GUID);
  if (written <= 0 || (size_t)written >= sizeof(material))
    return -1;
  unsigned char digest[SHA_DIGEST_LENGTH];
  SHA1((const unsigned char *)material, (size_t)written, digest);
  if (EVP_EncodeBlock((unsigned char *)out, digest, SHA_DIGEST_LENGTH) + 1 >
      (int)capacity)
    return -1;
  return 0;
}

static int send_frame(Conn *conn, int fin, unsigned char opcode,
                      const unsigned char *payload, size_t length) {
  unsigned char header[10];
  size_t header_length = 0;
  header[header_length++] = (unsigned char)((fin ? 0x80 : 0x00) | (opcode & 0x0F));
  if (length < 126) {
    header[header_length++] = (unsigned char)length;
  } else if (length <= 65535) {
    header[header_length++] = 126;
    header[header_length++] = (unsigned char)(length >> 8);
    header[header_length++] = (unsigned char)length;
  } else {
    header[header_length++] = 127;
    for (int i = 0; i < 8; i++)
      header[header_length++] = (unsigned char)(length >> (56 - i * 8));
  }
  if (send_all(conn, header, header_length) != 0)
    return -1;
  if (length > 0 && send_all(conn, payload, length) != 0)
    return -1;
  return 0;
}

static int read_frame(Conn *conn, int *fin, unsigned char *opcode,
                      unsigned char **payload, size_t *length) {
  unsigned char header[2];
  if (read_exact(conn, header, 2) != 0)
    return -1;
  *fin = (header[0] & 0x80) != 0;
  *opcode = header[0] & 0x0F;
  int masked = (header[1] & 0x80) != 0;
  if (!masked)
    return -1;
  size_t declared = header[1] & 0x7F;
  if (declared == 126) {
    unsigned char extended[2];
    if (read_exact(conn, extended, 2) != 0)
      return -1;
    declared = ((size_t)extended[0] << 8) | extended[1];
  } else if (declared == 127) {
    unsigned char extended[8];
    if (read_exact(conn, extended, 8) != 0)
      return -1;
    declared = 0;
    for (int i = 0; i < 8; i++)
      declared = (declared << 8) | extended[i];
  }
  if ((*opcode & 0x08) != 0 && (!*fin || declared > 125))
    return -1;
  unsigned char mask[4];
  if (read_exact(conn, mask, 4) != 0)
    return -1;
  unsigned char *bytes = NULL;
  if (declared > 0) {
    bytes = malloc(declared);
    if (bytes == NULL)
      return -1;
    if (read_exact(conn, bytes, declared) != 0) {
      free(bytes);
      return -1;
    }
    for (size_t i = 0; i < declared; i++)
      bytes[i] ^= mask[i % 4];
  }
  *payload = bytes;
  *length = declared;
  return 0;
}

typedef struct {
  SSL_CTX *context;
  int require_client;
  unsigned accepted;
  unsigned requests;
  unsigned long long request_bytes;
} Server;

static void handle_connection(Server *server, int fd) {
  server->accepted++;
  SSL *ssl = SSL_new(server->context);
  if (ssl == NULL) {
    report_openssl("SSL_new");
    close(fd);
    return;
  }
  if (SSL_set_fd(ssl, fd) != 1) {
    report_openssl("SSL_set_fd");
    SSL_free(ssl);
    close(fd);
    return;
  }
  if (SSL_accept(ssl) != 1) {
    if (server->require_client) {
      printf("ALERT_SENT\n");
      fflush(stdout);
      hold_open(fd);
    } else {
      printf("HANDSHAKE_FAILED\n");
      fflush(stdout);
    }
    SSL_free(ssl);
    close(fd);
    return;
  }
  report_session(ssl);
  if (server->require_client)
    report_subject(ssl);
  Conn conn = {.fd = fd, .ssl = ssl};
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  if (read_request_head(&conn, head, sizeof head, &head_length) != 0) {
    SSL_free(ssl);
    close(fd);
    return;
  }
  server->requests++;
  server->request_bytes += (unsigned long long)head_length;
  print_hex(head, head_length);

  char key[128];
  char accept[64];
  if (field_value(head, head_length, "Sec-WebSocket-Key", key, sizeof key) != 0 ||
      accept_key(key, accept, sizeof accept) != 0) {
    printf("BAD_UPGRADE\n");
    fflush(stdout);
    SSL_free(ssl);
    close(fd);
    return;
  }
  char response[512];
  int written = snprintf(response, sizeof response,
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(response) ||
      send_all(&conn, response, (size_t)written) != 0) {
    SSL_free(ssl);
    close(fd);
    return;
  }

  for (;;) {
    int fin;
    unsigned char opcode;
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, &fin, &opcode, &payload, &length) != 0) {
      free(payload);
      break;
    }
    if (opcode == 0x1 || opcode == 0x2) {
      if (send_frame(&conn, fin, opcode, payload, length) != 0) {
        free(payload);
        break;
      }
    } else if (opcode == 0x9) {
      if (send_frame(&conn, 1, 0xA, payload, length) != 0) {
        free(payload);
        break;
      }
    } else if (opcode == 0x8) {
      (void)send_frame(&conn, 1, 0x8, payload, length);
      free(payload);
      printf("CLOSED\n");
      fflush(stdout);
      break;
    }
    free(payload);
  }
  (void)SSL_shutdown(ssl);
  SSL_free(ssl);
  close(fd);
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);
  const char *cert = NULL;
  const char *key = NULL;
  const char *client_ca = NULL;
  int require_client = 0;
  for (int i = 1; i < argc; i++) {
    const char *flag = argv[i];
    if (strcmp(flag, "--require-client") == 0) {
      require_client = 1;
      continue;
    }
    if (i + 1 >= argc) {
      fprintf(stderr, "wss-server-name peer: %s needs a value\n", flag);
      return 2;
    }
    const char *value = argv[++i];
    if (strcmp(flag, "--cert") == 0)
      cert = value;
    else if (strcmp(flag, "--key") == 0)
      key = value;
    else if (strcmp(flag, "--client-ca") == 0)
      client_ca = value;
    else {
      fprintf(stderr, "wss-server-name peer: unknown argument %s\n", flag);
      return 2;
    }
  }
  if (cert == NULL || key == NULL) {
    fprintf(stderr, "wss-server-name peer: --cert and --key are required\n");
    return 2;
  }
  if (require_client && client_ca == NULL) {
    fprintf(stderr, "wss-server-name peer: --require-client needs --client-ca\n");
    return 2;
  }
  Server server;
  memset(&server, 0, sizeof server);
  server.require_client = require_client;
  server.context = SSL_CTX_new(TLS_server_method());
  if (server.context == NULL) {
    report_openssl("SSL_CTX_new");
    return 1;
  }
  if (require_client) {
    if (SSL_CTX_set_min_proto_version(server.context, TLS1_3_VERSION) != 1 ||
        SSL_CTX_set_max_proto_version(server.context, TLS1_3_VERSION) != 1) {
      report_openssl("TLS 1.3 bounds");
      SSL_CTX_free(server.context);
      return 1;
    }
    if (SSL_CTX_load_verify_locations(server.context, client_ca, NULL) != 1) {
      report_openssl("client CA");
      SSL_CTX_free(server.context);
      return 1;
    }
    SSL_CTX_set_verify(server.context,
                       SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
  } else {
    SSL_CTX_set_min_proto_version(server.context, TLS1_2_VERSION);
  }
  if (SSL_CTX_use_certificate_chain_file(server.context, cert) != 1 ||
      SSL_CTX_use_PrivateKey_file(server.context, key, SSL_FILETYPE_PEM) != 1 ||
      SSL_CTX_check_private_key(server.context) != 1) {
    report_openssl("server credentials");
    SSL_CTX_free(server.context);
    return 1;
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("wss-server-name peer: socket");
    SSL_CTX_free(server.context);
    return 1;
  }
  int reuse = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("wss-server-name peer: bind");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  if (listen(listener, 4) != 0) {
    perror("wss-server-name peer: listen");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  struct sockaddr_in bound;
  socklen_t bound_length = sizeof bound;
  if (getsockname(listener, (struct sockaddr *)&bound, &bound_length) != 0) {
    perror("wss-server-name peer: getsockname");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  printf("PORT %d\n", (int)ntohs(bound.sin_port));
  printf("LISTENING\n");
  fflush(stdout);

  char line[256];
  size_t line_used = 0;
  for (;;) {
    struct pollfd fds[2];
    fds[0].fd = listener;
    fds[0].events = POLLIN;
    fds[0].revents = 0;
    fds[1].fd = STDIN_FILENO;
    fds[1].events = POLLIN;
    fds[1].revents = 0;
    int ready = poll(fds, 2, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      perror("wss-server-name peer: poll");
      break;
    }
    if (fds[0].revents & POLLIN) {
      int client = accept(listener, NULL, NULL);
      if (client >= 0)
        handle_connection(&server, client);
    }
    if (fds[1].revents & (POLLIN | POLLHUP)) {
      char chunk[128];
      ssize_t got = read(STDIN_FILENO, chunk, sizeof chunk);
      if (got <= 0)
        break;
      for (ssize_t i = 0; i < got; i++) {
        char c = chunk[i];
        if (c == '\n') {
          line[line_used] = '\0';
          line_used = 0;
          if (strcmp(line, "COUNT") == 0) {
            printf("ACCEPT_COUNT %u\n", server.accepted);
            printf("REQUEST_COUNT %u\n", server.requests);
            printf("REQUEST_BYTES %llu\n", server.request_bytes);
            printf("COUNT_END\n");
            fflush(stdout);
          } else if (strcmp(line, "STOP") == 0) {
            goto done;
          }
        } else if (line_used + 1 < sizeof line) {
          line[line_used++] = c;
        }
      }
    }
  }
done:
  close(listener);
  SSL_CTX_free(server.context);
  return 0;
}
