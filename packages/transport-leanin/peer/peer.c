/*
 * The package-local loopback peer for the transport-leanin checks.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, serves one connection, and exits.
 * No public network and no external service: one C program with the POSIX socket interface and,
 * for the TLS modes, OpenSSL's server API.
 *
 * Plain modes:
 *   normal    Content-Length 200 response with a fixed binary body
 *   chunked   chunked 200 response with one body chunk and one trailer field
 *   close     close-delimited 200 response
 *   hold      send a response head and one body byte, print READY, then block until the client
 *             closes; print CLOSED after the FIN as telemetry only (the check observes release
 *             through the close call's own completion and never reads this line)
 *   stall     read the request, print READY, then block until the client closes
 *
 * TLS modes (require --cert and --key):
 *   tls             Content-Length 200 response, then a close_notify
 *   tls-close       close-delimited 200 response, then a close_notify
 *   tls-truncated   close-delimited body, then the TCP stream ends without a close_notify
 *   tls-stall       handshake, read the request, print READY, then block until the client closes
 *   tls-alpn-h1     select ALPN http/1.1, report REQUEST once the decrypted request line arrives,
 *                   then serve the Content-Length response and a close_notify
 *   tls-alpn-h2     select ALPN h2, then report REQUEST if an HTTP/1.x request line arrives on the
 *                   decrypted channel or NO_REQUEST if the transport ends before one does
 *   tls-alpn-first  select the first protocol in the client's ALPN offer that the peer supports,
 *                   then report REQUEST if an HTTP/1.x request line arrives on the decrypted
 *                   channel or NO_REQUEST if the transport ends before one does; serve the
 *                   Content-Length response when the selection is http/1.1
 *
 * The certificate the client verifies is the DNS name `localhost`, so the TLS client's URL host
 * must be `localhost`; the peer still listens on 127.0.0.1.
 *
 * Usage:
 *   peer normal|chunked|close|hold|stall [--accept-log <path>]
 *   peer tls|tls-close|tls-truncated|tls-stall|tls-alpn-h1|tls-alpn-h2|tls-alpn-first
 *        --cert <pem> --key <pem> [--accept-log <path>]
 *
 * `--accept-log <path>` appends one `ACCEPT` line to <path> for every TCP connection the listener
 * accepts, and closes the file before the connection is served. The file is therefore a settled
 * count once the peer is stopped: an absent or empty file means nothing was accepted, one line
 * means exactly one connection. A log that cannot be written fails the peer rather than leaving a
 * driver unable to tell a refused connection from a broken marker.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define HEAD_CAP 65536u

static const unsigned char fixed_body[] = {0x00, 0x01, 0xFF, 'o', 'k'};

static int send_all(int fd, const void *data, size_t length) {
  const unsigned char *bytes = data;
  while (length > 0) {
    ssize_t sent = send(fd, bytes, length, MSG_NOSIGNAL);
    if (sent < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

/* Read until the request head's terminating CRLFCRLF. */
static int read_head_plain(int fd, unsigned char *buffer, size_t capacity) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, capacity - used, 0);
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n')
        return 0;
    }
  }
  return -1;
}

static int send_all_tls(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = data;
  while (length > 0) {
    int sent = SSL_write(ssl, bytes, (int)(length > 16384 ? 16384 : length));
    if (sent <= 0)
      return -1;
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int read_head_tls(SSL *ssl, unsigned char *buffer, size_t capacity) {
  size_t used = 0;
  while (used < capacity) {
    int received = SSL_read(ssl, buffer + used, (int)(capacity - used));
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n')
        return 0;
    }
  }
  return -1;
}

/* Choose the one protocol a detector mode offers, if the client offered it too. A pointer into
 * the client's list stays valid for the selection, so the caller's list is not copied. A client
 * that did not offer it fails the handshake rather than continuing with no protocol. */
static int select_alpn(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                       const unsigned char *in, unsigned int inlen, void *arg) {
  (void)ssl;
  const char *wanted = arg;
  size_t wanted_length = strlen(wanted);
  unsigned int used = 0;
  while (used < inlen) {
    unsigned int length = in[used];
    if (used + 1 + length > inlen)
      break;
    if ((size_t)length == wanted_length &&
        memcmp(in + used + 1, wanted, wanted_length) == 0) {
      *out = in + used + 1;
      *outlen = (unsigned char)length;
      return SSL_TLSEXT_ERR_OK;
    }
    used += 1 + length;
  }
  return SSL_TLSEXT_ERR_ALERT_FATAL;
}

/* The protocol `select_alpn_first` chose, copied out of the client's list, whose storage need not
 * outlive the handshake. */
struct alpn_first_choice {
  char name[16];
};

/* Choose the first protocol in the client's offered list that the peer supports, so the client's
 * offer order alone decides the selection. A client that offered none the peer supports fails the
 * handshake rather than continuing with no protocol. */
static int select_alpn_first(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                             const unsigned char *in, unsigned int inlen, void *arg) {
  (void)ssl;
  struct alpn_first_choice *choice = arg;
  unsigned int used = 0;
  while (used < inlen) {
    unsigned int length = in[used];
    const unsigned char *name;
    if (used + 1 + length > inlen)
      break;
    name = in + used + 1;
    if ((length == 2 && memcmp(name, "h2", 2) == 0) ||
        (length == 8 && memcmp(name, "http/1.1", 8) == 0)) {
      if ((size_t)length >= sizeof choice->name)
        return SSL_TLSEXT_ERR_ALERT_FATAL;
      memcpy(choice->name, name, length);
      choice->name[length] = '\0';
      *out = name;
      *outlen = (unsigned char)length;
      return SSL_TLSEXT_ERR_OK;
    }
    used += 1 + length;
  }
  return SSL_TLSEXT_ERR_ALERT_FATAL;
}

/* Whether the decrypted channel begins with an HTTP/1.x request line. Reads until the request head
 * completes, the buffer fills, or the transport ends, so a client that sends no application bytes
 * reports no request. */
static int detect_http_request(SSL *ssl) {
  unsigned char buffer[4096];
  size_t used = 0;
  int complete = 0;
  while (used < sizeof buffer) {
    int received = SSL_read(ssl, buffer + used, (int)(sizeof buffer - used));
    if (received <= 0)
      break;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        complete = 1;
        break;
      }
    }
    if (complete)
      break;
  }
  for (size_t i = 0; i + 8 <= used; i++) {
    if (memcmp(buffer + i, " HTTP/1.", 8) == 0) {
      for (size_t j = 0; j < i; j++) {
        if (buffer[j] == '\r' || buffer[j] == '\n')
          return 0;
      }
      return 1;
    }
  }
  return 0;
}

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

/* Append one `ACCEPT` line for a connection the listener accepted, and close the file before the
 * connection is served, so the log is complete and readable even if the peer is stopped while the
 * connection is still open. */
static int record_accept(const char *path) {
  FILE *log = fopen(path, "a");
  if (log == NULL) {
    fprintf(stderr, "peer: cannot open the accept log: %s\n", strerror(errno));
    return -1;
  }
  if (fputs("ACCEPT\n", log) == EOF || fflush(log) != 0) {
    fprintf(stderr, "peer: cannot write the accept log\n");
    fclose(log);
    return -1;
  }
  if (fclose(log) != 0) {
    fprintf(stderr, "peer: cannot close the accept log\n");
    return -1;
  }
  return 0;
}

static int serve_plain(int client, const char *mode) {
  unsigned char head[HEAD_CAP];
  if (read_head_plain(client, head, sizeof head) != 0) {
    fprintf(stderr, "peer: the request head did not arrive\n");
    return -1;
  }
  if (strcmp(mode, "hold") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    static const unsigned char hold_body[] = {0x5A};
    if (send_all(client, reply, sizeof(reply) - 1) != 0)
      return -1;
    if (send_all(client, hold_body, sizeof hold_body) != 0)
      return -1;
    printf("READY\n");
    fflush(stdout);
    unsigned char discard[256];
    for (;;) {
      ssize_t received = recv(client, discard, sizeof discard, 0);
      if (received > 0)
        continue;
      if (received == 0) {
        /* Telemetry only: the check asserts release through the close call's completion and never
         * reads this line. Report an orderly end before the process exits; a reset is not one. */
        printf("CLOSED\n");
        fflush(stdout);
        return 0;
      }
      if (errno == EINTR)
        continue;
      fprintf(stderr, "peer: the hold connection ended with %s\n", strerror(errno));
      return -1;
    }
  }
  if (strcmp(mode, "stall") == 0) {
    unsigned char discard[256];
    printf("READY\n");
    fflush(stdout);
    while (recv(client, discard, sizeof discard, 0) > 0) {
    }
    return 0;
  }
  if (strcmp(mode, "normal") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    if (send_all(client, reply, sizeof(reply) - 1) != 0)
      return -1;
    return send_all(client, fixed_body, sizeof fixed_body);
  }
  if (strcmp(mode, "chunked") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        "5\r\nhello\r\n"
        "0\r\n"
        "X-Trailer: yes\r\n"
        "\r\n";
    return send_all(client, reply, sizeof(reply) - 1);
  }
  if (strcmp(mode, "close") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"
        "close-delimited";
    return send_all(client, reply, sizeof(reply) - 1);
  }
  fprintf(stderr, "peer: unknown plaintext mode %s\n", mode);
  return -1;
}

static SSL_CTX *make_server_context(const char *cert, const char *key) {
  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL) {
    report_openssl("SSL_CTX_new");
    return NULL;
  }
  if (SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION) != 1) {
    report_openssl("SSL_CTX_set_min_proto_version");
    SSL_CTX_free(context);
    return NULL;
  }
  SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_use_certificate_chain_file(context, cert) != 1) {
    report_openssl("SSL_CTX_use_certificate_chain_file");
    SSL_CTX_free(context);
    return NULL;
  }
  if (SSL_CTX_use_PrivateKey_file(context, key, SSL_FILETYPE_PEM) != 1) {
    report_openssl("SSL_CTX_use_PrivateKey_file");
    SSL_CTX_free(context);
    return NULL;
  }
  if (SSL_CTX_check_private_key(context) != 1) {
    report_openssl("SSL_CTX_check_private_key");
    SSL_CTX_free(context);
    return NULL;
  }
  return context;
}

static int serve_tls(int client, const char *mode, const char *cert, const char *key) {
  SSL_CTX *context = make_server_context(cert, key);
  if (context == NULL)
    return -1;
  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    report_openssl("SSL_new");
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_set_fd(ssl, client) != 1) {
    report_openssl("SSL_set_fd");
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  const char *alpn_choice = NULL;
  int alpn_first_mode = 0;
  struct alpn_first_choice alpn_first;
  memset(&alpn_first, 0, sizeof alpn_first);
  if (strcmp(mode, "tls-alpn-h2") == 0)
    alpn_choice = "h2";
  else if (strcmp(mode, "tls-alpn-h1") == 0)
    alpn_choice = "http/1.1";
  else if (strcmp(mode, "tls-alpn-first") == 0)
    alpn_first_mode = 1;
  if (alpn_choice != NULL)
    SSL_CTX_set_alpn_select_cb(context, select_alpn, (void *)alpn_choice);
  else if (alpn_first_mode)
    SSL_CTX_set_alpn_select_cb(context, select_alpn_first, &alpn_first);
  if (SSL_accept(ssl) != 1) {
    fprintf(stderr, "peer: TLS handshake did not complete\n");
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  if (alpn_choice != NULL || alpn_first_mode) {
    int request = detect_http_request(ssl);
    int serve_h1 = alpn_first_mode
        ? strcmp(alpn_first.name, "http/1.1") == 0
        : strcmp(mode, "tls-alpn-h1") == 0;
    printf("%s\n", request ? "REQUEST" : "NO_REQUEST");
    fflush(stdout);
    if (request && serve_h1) {
      static const char reply[] =
          "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
      if (send_all_tls(ssl, reply, sizeof(reply) - 1) != 0 ||
          send_all_tls(ssl, fixed_body, sizeof fixed_body) != 0) {
        SSL_set_quiet_shutdown(ssl, 1);
        SSL_free(ssl);
        SSL_CTX_free(context);
        return -1;
      }
      (void)SSL_shutdown(ssl);
    } else {
      SSL_set_quiet_shutdown(ssl, 1);
    }
    SSL_free(ssl);
    SSL_CTX_free(context);
    return 0;
  }
  unsigned char head[HEAD_CAP];
  if (read_head_tls(ssl, head, sizeof head) != 0) {
    fprintf(stderr, "peer: the request head did not arrive\n");
    SSL_set_quiet_shutdown(ssl, 1);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  if (strcmp(mode, "tls-stall") == 0) {
    unsigned char discard[256];
    printf("READY\n");
    fflush(stdout);
    while (SSL_read(ssl, discard, sizeof discard) > 0) {
    }
    SSL_set_quiet_shutdown(ssl, 1);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return 0;
  }
  if (strcmp(mode, "tls") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    if (send_all_tls(ssl, reply, sizeof(reply) - 1) != 0 ||
        send_all_tls(ssl, fixed_body, sizeof fixed_body) != 0) {
      SSL_set_quiet_shutdown(ssl, 1);
      SSL_free(ssl);
      SSL_CTX_free(context);
      return -1;
    }
    (void)SSL_shutdown(ssl);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return 0;
  }
  if (strcmp(mode, "tls-close") == 0 || strcmp(mode, "tls-truncated") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"
        "close-delimited";
    if (send_all_tls(ssl, reply, sizeof(reply) - 1) != 0) {
      SSL_set_quiet_shutdown(ssl, 1);
      SSL_free(ssl);
      SSL_CTX_free(context);
      return -1;
    }
    if (strcmp(mode, "tls-close") == 0)
      (void)SSL_shutdown(ssl);
    else
      SSL_set_quiet_shutdown(ssl, 1);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return 0;
  }
  fprintf(stderr, "peer: unknown TLS mode %s\n", mode);
  SSL_set_quiet_shutdown(ssl, 1);
  SSL_free(ssl);
  SSL_CTX_free(context);
  return -1;
}

int main(int argc, char **argv) {
  if (argc < 2) {
    fprintf(stderr,
            "usage: %s normal|chunked|close|hold|stall|tls|tls-close|tls-truncated|tls-stall|"
            "tls-alpn-h1|tls-alpn-h2|tls-alpn-first [--cert pem --key pem] [--accept-log path]\n",
            argv[0]);
    return 2;
  }
  const char *mode = argv[1];
  const char *cert = NULL;
  const char *key = NULL;
  const char *accept_log = NULL;
  for (int i = 2; i + 1 < argc; i += 2) {
    if (strcmp(argv[i], "--cert") == 0)
      cert = argv[i + 1];
    else if (strcmp(argv[i], "--key") == 0)
      key = argv[i + 1];
    else if (strcmp(argv[i], "--accept-log") == 0)
      accept_log = argv[i + 1];
    else {
      fprintf(stderr, "peer: unknown argument %s\n", argv[i]);
      return 2;
    }
  }
  int tls = strncmp(mode, "tls", 3) == 0;
  if (tls && (cert == NULL || key == NULL)) {
    fprintf(stderr, "peer: the TLS modes require --cert and --key\n");
    return 2;
  }

  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("peer: socket");
    return 1;
  }
  int reuse = 1;
  (void)setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("peer: getsockname");
    close(listener);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  if (client < 0) {
    perror("peer: accept");
    close(listener);
    return 1;
  }
  if (accept_log != NULL && record_accept(accept_log) != 0) {
    close(client);
    close(listener);
    return 1;
  }
  int status = tls ? serve_tls(client, mode, cert, key) : serve_plain(client, mode);
  close(client);
  close(listener);
  return status == 0 ? 0 : 1;
}
