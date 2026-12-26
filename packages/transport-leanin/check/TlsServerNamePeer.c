/*
 * A loopback TLS HTTP/1.1 peer for the TLS server-name override contract.
 *
 * The peer binds only 127.0.0.1 on an ephemeral port, prints `PORT <n>` followed by
 * `LISTENING`, and serves every accepted connection with the configured certificate and key.
 * On standard input it accepts two commands:
 *
 *   COUNT   print `ACCEPT_COUNT <n>`, `REQUEST_COUNT <m>`, and `REQUEST_BYTES <b>`, then flush
 *   STOP    exit cleanly
 *
 * A connection whose TLS handshake completes and whose HTTP request head arrives is answered
 * with a `200 OK`, `Content-Length: 2`, `Connection: close` response carrying the body `ok`.
 * The peer reports the exact request head as one `HEAD <hex>` line. With `--require-client
 * --client-ca <pem>` it requires a TLS 1.3 client certificate issued by that authority, prints
 * one `SUBJECT <rfc2253>` line after a verified handshake, and prints `ALERT_SENT` when the
 * handshake is refused for a missing identity.
 *
 * Arguments:
 *   --cert <pem> --key <pem> [--require-client --client-ca <pem>]
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "tls-server-name peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "tls-server-name peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

static int send_all(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = data;
  size_t sent = 0;
  while (sent < length) {
    int written = SSL_write(ssl, bytes + sent, (int)(length - sent));
    if (written <= 0)
      return 0;
    sent += (size_t)written;
  }
  return 1;
}

static int read_request_head(SSL *ssl, unsigned char *buffer, size_t capacity,
                             size_t *used_out) {
  size_t used = 0;
  while (used < capacity) {
    int received = SSL_read(ssl, buffer + used, (int)(capacity - used));
    if (received <= 0)
      return 0;
    used += (size_t)received;
    if (used >= 4 && memcmp(buffer + used - 4, "\r\n\r\n", 4) == 0) {
      *used_out = used;
      return 1;
    }
  }
  return 0;
}

static void print_hex(const unsigned char *bytes, size_t length) {
  printf("HEAD ");
  for (size_t i = 0; i < length; i++)
    printf("%02x", bytes[i]);
  printf("\n");
  fflush(stdout);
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
    } else {
      printf("HANDSHAKE_FAILED\n");
      fflush(stdout);
    }
    SSL_free(ssl);
    close(fd);
    return;
  }
  if (server->require_client)
    report_subject(ssl);
  unsigned char head[65536];
  size_t head_length = 0;
  if (read_request_head(ssl, head, sizeof head, &head_length) == 1) {
    server->requests++;
    server->request_bytes += (unsigned long long)head_length;
    print_hex(head, head_length);
    static const char reply_head[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n";
    if (send_all(ssl, reply_head, sizeof reply_head - 1)) {
      static const char body[] = "ok";
      (void)send_all(ssl, body, sizeof body - 1);
    }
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
      fprintf(stderr, "tls-server-name peer: %s needs a value\n", flag);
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
      fprintf(stderr, "tls-server-name peer: unknown argument %s\n", flag);
      return 2;
    }
  }
  if (cert == NULL || key == NULL) {
    fprintf(stderr, "tls-server-name peer: --cert and --key are required\n");
    return 2;
  }
  if (require_client && client_ca == NULL) {
    fprintf(stderr, "tls-server-name peer: --require-client needs --client-ca\n");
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
    perror("tls-server-name peer: socket");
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
    perror("tls-server-name peer: bind");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  if (listen(listener, 4) != 0) {
    perror("tls-server-name peer: listen");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  struct sockaddr_in bound;
  socklen_t bound_length = sizeof bound;
  if (getsockname(listener, (struct sockaddr *)&bound, &bound_length) != 0) {
    perror("tls-server-name peer: getsockname");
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
      perror("tls-server-name peer: poll");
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
