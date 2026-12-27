/*
 * A loopback capture peer for the TransportStd deferred BodySource contract.
 *
 * The peer binds only 127.0.0.1 on an ephemeral port and prints one readiness line,
 * `PORT <n>`, on stdout. It accepts one connection per process, in either TLS mode
 * (`--tls <cert> <key>`) or plain TCP mode (`--plain`).
 *
 * It reads the request head one byte at a time through `\r\n\r\n`, parses the declared
 * `Content-Length` and `Connection` fields, reads exactly the declared body length while
 * streaming the bytes into an FNV-1a 64 accumulator (no whole-body buffer), then responds:
 *
 *   HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\nbody-ok
 *
 * After the connection ends, whether after a complete body or after an early EOF or TLS
 * error, it prints one report line:
 *
 *   REPORT head_hex=<lowercase hex of the received head octets> body_bytes=<n> body_fnv=<16 lowercase hex digits> complete=<0|1>
 *
 * and exits 0 only when it sent the response after reading the complete declared body.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

enum { HEAD_CAPACITY = 65536, BODY_CHUNK = 16384 };

#define FNV_OFFSET 0xcbf29ce484222325ULL
#define FNV_PRIME 0x100000001b3ULL

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "bodysource peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "bodysource peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

typedef struct {
  SSL *ssl;
  int fd;
} Connection;

static int connection_read(Connection *connection, unsigned char *buffer,
                           size_t length) {
  if (length == 0)
    return 0;
  if (connection->ssl != NULL) {
    int received = SSL_read(connection->ssl, buffer, (int)length);
    if (received > 0)
      return received;
    return 0;
  }
  for (;;) {
    ssize_t received = recv(connection->fd, buffer, length, 0);
    if (received > 0)
      return (int)received;
    if (received < 0 && errno == EINTR)
      continue;
    return 0;
  }
}

static int connection_write_all(Connection *connection, const void *data,
                                size_t length) {
  const unsigned char *bytes = data;
  size_t sent = 0;
  while (sent < length) {
    if (connection->ssl != NULL) {
      int written = SSL_write(connection->ssl, bytes + sent,
                              (int)(length - sent));
      if (written <= 0)
        return 0;
      sent += (size_t)written;
    } else {
      ssize_t written =
          send(connection->fd, bytes + sent, length - sent, MSG_NOSIGNAL);
      if (written > 0) {
        sent += (size_t)written;
        continue;
      }
      if (written < 0 && errno == EINTR)
        continue;
      return 0;
    }
  }
  return 1;
}

/* Read the head one octet at a time so no body octet is consumed past `\r\n\r\n`. */
static int read_request_head(Connection *connection, unsigned char *head,
                             size_t capacity, size_t *used_out) {
  size_t used = 0;
  while (used < capacity) {
    int received = connection_read(connection, head + used, 1);
    if (received <= 0) {
      *used_out = used;
      return 0;
    }
    used++;
    if (used >= 4 && memcmp(head + used - 4, "\r\n\r\n", 4) == 0) {
      *used_out = used;
      return 1;
    }
  }
  *used_out = used;
  return 0;
}

static int ascii_case_equal(char left, char right) {
  if (left >= 'A' && left <= 'Z')
    left = (char)(left - 'A' + 'a');
  if (right >= 'A' && right <= 'Z')
    right = (char)(right - 'A' + 'a');
  return left == right;
}

static int name_equals(const unsigned char *name, size_t length,
                       const char *wanted) {
  size_t wanted_length = strlen(wanted);
  if (length != wanted_length)
    return 0;
  for (size_t i = 0; i < length; i++) {
    if (!ascii_case_equal((char)name[i], wanted[i]))
      return 0;
  }
  return 1;
}

/* Copy the first value of the named header from the received head, or return 0 when the
   head does not carry that field. */
static int find_header(const unsigned char *head, size_t head_length,
                       const char *name, char *out, size_t out_capacity) {
  size_t index = 0;
  while (index < head_length) {
    size_t line_start = index;
    while (index < head_length && head[index] != '\n')
      index++;
    size_t line_end = index;
    if (index < head_length)
      index++;
    if (line_end > line_start && head[line_end - 1] == '\r')
      line_end--;
    if (line_end == line_start)
      continue;
    size_t colon = line_start;
    while (colon < line_end && head[colon] != ':')
      colon++;
    if (colon == line_end)
      continue;
    if (!name_equals(head + line_start, colon - line_start, name))
      continue;
    size_t value_start = colon + 1;
    while (value_start < line_end &&
           (head[value_start] == ' ' || head[value_start] == '\t'))
      value_start++;
    size_t value_end = line_end;
    while (value_end > value_start &&
           (head[value_end - 1] == ' ' || head[value_end - 1] == '\t'))
      value_end--;
    size_t value_length = value_end - value_start;
    if (value_length + 1 > out_capacity)
      return 0;
    memcpy(out, head + value_start, value_length);
    out[value_length] = '\0';
    return 1;
  }
  return 0;
}

static int parse_content_length(const char *text, unsigned long long *out) {
  if (*text == '\0')
    return 0;
  unsigned long long value = 0;
  for (const char *cursor = text; *cursor != '\0'; cursor++) {
    if (*cursor < '0' || *cursor > '9')
      return 0;
    unsigned long long digit = (unsigned long long)(*cursor - '0');
    if (value > (UINT64_MAX - digit) / 10)
      return 0;
    value = value * 10 + digit;
  }
  *out = value;
  return 1;
}

static void print_report(const unsigned char *head, size_t head_length,
                         unsigned long long body_bytes, uint64_t digest,
                         int complete) {
  printf("REPORT head_hex=");
  for (size_t i = 0; i < head_length; i++)
    printf("%02x", head[i]);
  printf(" body_bytes=%llu body_fnv=%016llx complete=%d\n", body_bytes,
         (unsigned long long)digest, complete);
  fflush(stdout);
}

static int handle_connection(Connection *connection, int fd) {
  static const char response[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\nbody-ok";
  unsigned char head[HEAD_CAPACITY];
  size_t head_length = 0;
  unsigned long long body_bytes = 0;
  uint64_t digest = FNV_OFFSET;
  int complete = 0;

  int head_ok =
      read_request_head(connection, head, sizeof head, &head_length);
  char content_length[64];
  char connection_field[64];
  unsigned long long declared = 0;
  int parsed_length = 0;
  if (head_ok &&
      find_header(head, head_length, "content-length", content_length,
                  sizeof content_length)) {
    parsed_length = parse_content_length(content_length, &declared);
  }
  (void)find_header(head, head_length, "connection", connection_field,
                    sizeof connection_field);

  if (head_ok && parsed_length) {
    unsigned char buffer[BODY_CHUNK];
    while (body_bytes < declared) {
      unsigned long long remaining = declared - body_bytes;
      size_t wanted = remaining < sizeof buffer ? (size_t)remaining
                                                : sizeof buffer;
      int received = connection_read(connection, buffer, wanted);
      if (received <= 0)
        break;
      for (int i = 0; i < received; i++) {
        digest ^= (uint64_t)buffer[i];
        digest *= FNV_PRIME;
      }
      body_bytes += (unsigned long long)received;
    }
    if (body_bytes == declared &&
        connection_write_all(connection, response, sizeof response - 1)) {
      complete = 1;
    }
  }

  if (connection->ssl != NULL) {
    (void)SSL_shutdown(connection->ssl);
    SSL_free(connection->ssl);
    connection->ssl = NULL;
  }
  close(fd);
  print_report(head, head_length, body_bytes, digest, complete);
  return complete ? 0 : 1;
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);

  int tls_mode = 0;
  int mode_seen = 0;
  const char *cert = NULL;
  const char *key = NULL;
  for (int i = 1; i < argc; i++) {
    const char *flag = argv[i];
    if (strcmp(flag, "--plain") == 0) {
      if (mode_seen) {
        fprintf(stderr, "bodysource peer: exactly one mode is required\n");
        return 2;
      }
      tls_mode = 0;
      mode_seen = 1;
    } else if (strcmp(flag, "--tls") == 0) {
      if (mode_seen || i + 2 >= argc) {
        fprintf(stderr, "bodysource peer: --tls needs <cert> <key>\n");
        return 2;
      }
      tls_mode = 1;
      mode_seen = 1;
      cert = argv[++i];
      key = argv[++i];
    } else {
      fprintf(stderr, "bodysource peer: unknown argument %s\n", flag);
      return 2;
    }
  }
  if (!mode_seen) {
    fprintf(stderr, "bodysource peer: one of --tls or --plain is required\n");
    return 2;
  }

  SSL_CTX *context = NULL;
  if (tls_mode) {
    context = SSL_CTX_new(TLS_server_method());
    if (context == NULL) {
      report_openssl("SSL_CTX_new");
      return 1;
    }
    if (SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION) != 1) {
      report_openssl("TLS 1.2 bounds");
      SSL_CTX_free(context);
      return 1;
    }
    if (SSL_CTX_use_certificate_chain_file(context, cert) != 1 ||
        SSL_CTX_use_PrivateKey_file(context, key, SSL_FILETYPE_PEM) != 1 ||
        SSL_CTX_check_private_key(context) != 1) {
      report_openssl("server credentials");
      SSL_CTX_free(context);
      return 1;
    }
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("bodysource peer: socket");
    if (context != NULL)
      SSL_CTX_free(context);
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
    perror("bodysource peer: bind");
    close(listener);
    if (context != NULL)
      SSL_CTX_free(context);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("bodysource peer: listen");
    close(listener);
    if (context != NULL)
      SSL_CTX_free(context);
    return 1;
  }
  struct sockaddr_in bound;
  socklen_t bound_length = sizeof bound;
  if (getsockname(listener, (struct sockaddr *)&bound, &bound_length) != 0) {
    perror("bodysource peer: getsockname");
    close(listener);
    if (context != NULL)
      SSL_CTX_free(context);
    return 1;
  }
  printf("PORT %d\n", (int)ntohs(bound.sin_port));
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  close(listener);
  if (client < 0) {
    perror("bodysource peer: accept");
    if (context != NULL)
      SSL_CTX_free(context);
    return 1;
  }

  Connection connection;
  connection.ssl = NULL;
  connection.fd = client;
  if (tls_mode) {
    SSL *ssl = SSL_new(context);
    if (ssl == NULL) {
      report_openssl("SSL_new");
      close(client);
      SSL_CTX_free(context);
      return 1;
    }
    if (SSL_set_fd(ssl, client) != 1) {
      report_openssl("SSL_set_fd");
      SSL_free(ssl);
      close(client);
      SSL_CTX_free(context);
      return 1;
    }
    if (SSL_accept(ssl) != 1) {
      report_openssl("SSL_accept");
      unsigned char empty_head[1] = {0};
      SSL_free(ssl);
      close(client);
      SSL_CTX_free(context);
      print_report(empty_head, 0, 0, FNV_OFFSET, 0);
      return 1;
    }
    connection.ssl = ssl;
  }

  int status = handle_connection(&connection, client);
  if (context != NULL)
    SSL_CTX_free(context);
  return status;
}
