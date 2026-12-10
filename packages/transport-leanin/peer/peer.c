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
 *   trickle   send a 200 response head with Content-Length 5, print READY, then release one body
 *             byte per line read from standard input, so a caller holding the injected clock alone
 *             decides at which instants `a`, `b`, `c`, `d`, and `e` arrive; after the fifth byte it
 *             reads until the client closes
 *   request-head  report the accepted carrier and the actual request head, send a fixed-length
 *                 response with no Connection field, then drain and count the carrier through EOF
 *   reuse     one carrier carries two sequential requests, each answered with a fixed-length
 *             response carrying no Connection field; report both actual heads on accept 1 and
 *             count every received byte through EOF
 *   reuse-distinct-response  one carrier carries two sequential requests; a request for `/caller-a`
 *             is answered with the body `first` and one for `/caller-b` with `other`, both
 *             fixed-length responses carrying no Connection field; report both actual heads on
 *             accept 1 and count every received byte through EOF
 *   reuse-close-header  accept two carriers; answer the first with a fixed-length response
 *             carrying `Connection: close`, then serve the second; report each request with its
 *             accept id and count each carrier through EOF
 *   reuse-close-delimited  accept two carriers; answer the first with a header-free
 *             close-delimited response and close it, then serve the second; report each request
 *             with its accept id and count each carrier through EOF
 *   guard     accept one carrier; if a complete request head unexpectedly arrives, answer it with
 *             a fixed-length zero-body response before draining, so a regressed caller cannot park
 *             waiting for a head; drain/count every client byte through EOF
 *   hold-count  accept one carrier, report the first request, send a response head and one body
 *             byte, then wait for a second request head or EOF; a second head is reported and
 *             answered, and the carrier is counted through EOF
 *   declared-body  accept one carrier and report its request head; report the declared
 *             Content-Length, every body byte the carrier supplied through EOF, the bytes beyond
 *             the declaration, and the payload as `BODY <accept> <declared> <received> <excess>
 *             <hex>`. `received` is the whole body count, so it includes `excess`; a body shorter
 *             than its declaration reports its reached EOF without waiting for more, and a body
 *             that fills its declaration is answered with the reusable response first, so a
 *             caller that ignored the body source still completes before the remaining bytes are
 *             counted
 *   declared-body-client  connect to a declared-body peer's loopback port, send one raw request
 *             declaring five bytes with seven body bytes, end the write side, and read the
 *             response through EOF; it is the detector's positive control and binds no listener
 *
 * The structured report rows are `ACCEPT <id>`, `REQUEST <accept> <ordinal> <bytes> <hex head>`,
 * `BODY <accept> <declared> <received> <excess> <hex payload>`, `BYTES <accept> <count>`, and a
 * closing `DONE`.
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
 *   tls-prefix-response  read the request head and a defined four-byte request-body prefix, print
 *                   `PREFIX <n>`, send the chunked 200 response with its `hello` body and
 *                   `X-Trailer: yes` trailer, then print `WROTE <n>`, keep the session open to
 *                   drain and count any further application bytes until the client's close or a
 *                   transport EOF, print `SUFFIX <n>`, and close with a close_notify; any other
 *                   session error instead prints `SUFFIX ERROR <reason>` and exits nonzero, so a
 *                   caller can release a gated source only after the response write and can read
 *                   the post-head request-body suffix once it has closed the carrier
 *   tls-prefix-client  connect to a tls-prefix-response peer's loopback port, verify the peer
 *                   against the caller's CA at the caller's host name, send one request head with
 *                   a four-byte body prefix, read and validate the peer's 200 response head, then
 *                   send a four-byte application suffix and the client's close_notify; it binds
 *                   no listener and is the positive control for the drain's suffix count
 *
 * The certificate the client verifies is the DNS name `localhost`, so the TLS client's URL host
 * must be `localhost`; the peer still listens on 127.0.0.1.
 *
 * Usage:
 *   peer normal|chunked|close|hold|stall|trickle|request-head|reuse|reuse-distinct-response|reuse-close-header|reuse-close-delimited|guard|hold-count|declared-body [--accept-log <path>]
 *   peer declared-body-client <port>
 *   peer tls-prefix-client <port> --ca <pem> --host <name>
 *   peer tls|tls-close|tls-truncated|tls-stall|tls-alpn-h1|tls-alpn-h2|tls-alpn-first|tls-prefix-response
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
#include <openssl/x509_vfy.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define HEAD_CAP 65536u
#define TLS_PREFIX_BYTES 4u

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

/* Read the request head and report how many body bytes the same reads carried past its
 * terminating CRLFCRLF, so a prefix mode counts the bytes it has already consumed. */
static int read_head_tls_prefix(SSL *ssl, unsigned char *buffer, size_t capacity,
                                size_t *body_bytes) {
  size_t used = 0;
  while (used < capacity) {
    int received = SSL_read(ssl, buffer + used, (int)(capacity - used));
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        *body_bytes = used - (i + 1);
        return 0;
      }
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
  if (strcmp(mode, "trickle") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    static const unsigned char body[] = {'a', 'b', 'c', 'd', 'e'};
    if (send_all(client, reply, sizeof(reply) - 1) != 0)
      return -1;
    printf("READY\n");
    fflush(stdout);
    for (size_t index = 0; index < sizeof body; ++index) {
      char command[64];
      /* The caller's clock, not this process, decides the instants: one line releases the next
       * body byte. A caller that has failed and closed the carrier leaves this at EOF. */
      if (fgets(command, sizeof command, stdin) == NULL)
        return 0;
      if (send_all(client, &body[index], 1) != 0)
        return -1;
    }
    {
      unsigned char discard[256];
      while (recv(client, discard, sizeof discard, 0) > 0) {
      }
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

/* Read one request head, reporting the exact number of bytes consumed. The report modes count
 * every client byte, including one that never completes a head, so the check can bind a carrier's
 * received total to the request heads it actually observed. */
static int read_head_count(int fd, unsigned char *buffer, size_t capacity, size_t *length) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, capacity - used, 0);
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        *length = used;
        return 0;
      }
    }
  }
  return -1;
}

/* Read one request head byte by byte, so the chunked upload's framing bytes stay unread. */
static int read_head_exact(int fd, unsigned char *buffer, size_t capacity, size_t *length) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, 1, 0);
    if (received <= 0)
      return -1;
    used += 1;
    if (used >= 4 && buffer[used - 4] == '\r' && buffer[used - 3] == '\n' &&
        buffer[used - 2] == '\r' && buffer[used - 1] == '\n') {
      *length = used;
      return 0;
    }
  }
  return -1;
}

/* Whether the request head carries the named field, compared without case. */
static int header_present(const unsigned char *head, size_t head_length, const char *name) {
  size_t name_length = strlen(name);
  const char *p = (const char *)head;
  const char *end = p + head_length;
  while (p < end) {
    const char *line_end = memchr(p, '\n', (size_t)(end - p));
    if (line_end == NULL)
      break;
    if ((size_t)(line_end - p) > name_length &&
        strncasecmp(p, name, name_length) == 0)
      return 1;
    p = line_end + 1;
  }
  return 0;
}

/* The decimal Content-Length value in the request head, or 0 when absent. */
static size_t header_content_length(const unsigned char *head, size_t head_length) {
  const char *p = (const char *)head;
  const char *end = p + head_length;
  while (p < end) {
    const char *line_end = memchr(p, '\n', (size_t)(end - p));
    if (line_end == NULL)
      break;
    if ((size_t)(line_end - p) > 15 &&
        strncasecmp(p, "Content-Length:", 15) == 0) {
      char digits[32];
      size_t count = 0;
      const char *value = p + 15;
      while (value < line_end && (*value == ' ' || *value == '\t'))
        value++;
      while (value < line_end && *value >= '0' && *value <= '9' &&
             count + 1 < sizeof(digits))
        digits[count++] = *value++;
      digits[count] = '\0';
      return (size_t)strtoul(digits, NULL, 10);
    }
    p = line_end + 1;
  }
  return 0;
}

/* Read one CRLF-terminated line, one byte at a time. */
static int read_crlf_line(int fd, unsigned char *line, size_t capacity, size_t *length) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, line + used, 1, 0);
    if (received <= 0)
      return -1;
    used += 1;
    if (line[used - 1] == '\n') {
      *length = used;
      return 0;
    }
  }
  return -1;
}

/* The chunk-size line's hexadecimal count, or -1 when the line carries no digits. */
static int parse_chunk_size(const unsigned char *line, size_t length, size_t *size) {
  size_t value = 0;
  int digits = 0;
  for (size_t i = 0; i < length; i++) {
    unsigned char c = line[i];
    unsigned int digit;
    if (c >= '0' && c <= '9')
      digit = (unsigned int)(c - '0');
    else if (c >= 'a' && c <= 'f')
      digit = (unsigned int)(c - 'a') + 10;
    else if (c >= 'A' && c <= 'F')
      digit = (unsigned int)(c - 'A') + 10;
    else
      break;
    value = value * 16 + digit;
    digits++;
  }
  if (digits == 0)
    return -1;
  *size = value;
  return 0;
}

static int read_exact(int fd, unsigned char *buffer, size_t count) {
  size_t got = 0;
  while (got < count) {
    ssize_t received = recv(fd, buffer + got, count - got, 0);
    if (received <= 0)
      return -1;
    got += (size_t)received;
  }
  return 0;
}

/* Read a request body up to its declared count, tolerating an early transport end. The observed
 * count is reported rather than failing the peer, so a source that supplies fewer bytes than it
 * declared is a measurement instead of a broken run. */
static int read_declared_body(int fd, size_t declared, unsigned char *body, size_t *received) {
  size_t got = 0;
  while (got < declared) {
    ssize_t count = recv(fd, body + got, declared - got, 0);
    if (count < 0) {
      if (errno == EINTR)
        continue;
      fprintf(stderr, "peer: the request body read ended with %s\n", strerror(errno));
      return -1;
    }
    if (count == 0)
      break;
    got += (size_t)count;
  }
  *received = got;
  return 0;
}

/* Consume every nonempty request chunk and report its payload. A request with no chunked framing
 * is reported with zero chunks, so an ignored source cannot leave the peer waiting. */
static int read_chunked_request(int fd, int accept) {
  unsigned char line[256];
  int ordinal = 0;
  for (;;) {
    size_t line_length = 0;
    if (read_crlf_line(fd, line, sizeof(line), &line_length) != 0) {
      fprintf(stderr, "peer: a chunk size line did not arrive\n");
      return -1;
    }
    size_t chunk_size = 0;
    if (parse_chunk_size(line, line_length, &chunk_size) != 0) {
      fprintf(stderr, "peer: a chunk size line did not carry a count\n");
      return -1;
    }
    if (chunk_size == 0) {
      for (;;) {
        size_t trailer_length = 0;
        if (read_crlf_line(fd, line, sizeof(line), &trailer_length) != 0) {
          fprintf(stderr, "peer: the chunked trailer section did not arrive\n");
          return -1;
        }
        if (trailer_length == 2 && line[0] == '\r' && line[1] == '\n')
          break;
      }
      return 0;
    }
    if (chunk_size > (1024u * 1024u)) {
      fprintf(stderr, "peer: a request chunk is larger than the peer's bound\n");
      return -1;
    }
    unsigned char *payload = malloc(chunk_size);
    if (payload == NULL)
      return -1;
    unsigned char terminator[2];
    if (read_exact(fd, payload, chunk_size) != 0 ||
        read_exact(fd, terminator, sizeof(terminator)) != 0 ||
        terminator[0] != '\r' || terminator[1] != '\n') {
      free(payload);
      fprintf(stderr, "peer: a request chunk ended without its CRLF\n");
      return -1;
    }
    ordinal += 1;
    printf("CHUNK %d %d %zu ", accept, ordinal, chunk_size);
    for (size_t i = 0; i < chunk_size; i++)
      printf("%02x", payload[i]);
    printf("\n");
    if (fflush(stdout) != 0) {
      free(payload);
      return -1;
    }
    free(payload);
  }
}

/* Read until a complete request head or EOF, counting every byte. Returns 1 when a complete head
 * arrived, 0 when the transport ended first, and -1 on an error. The reported length includes a
 * partial head, so a guard still counts bytes from a request that never completed. */
static int read_head_or_eof(int fd, unsigned char *buffer, size_t capacity, size_t *length) {
  size_t used = 0;
  for (;;) {
    if (used == capacity)
      return -1;
    ssize_t received = recv(fd, buffer + used, capacity - used, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    if (received == 0) {
      *length = used;
      return 0;
    }
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        *length = used;
        return 1;
      }
    }
  }
}

/* Read and discard every remaining client byte, so a report's count covers the carrier through
 * EOF rather than stopping at the last complete request. */
static long drain_count(int fd) {
  unsigned char scratch[512];
  long total = 0;
  for (;;) {
    ssize_t received = recv(fd, scratch, sizeof scratch, 0);
    if (received > 0) {
      total += (long)received;
      continue;
    }
    if (received == 0)
      return total;
    if (errno == EINTR)
      continue;
    return -1;
  }
}

/* Report one accepted carrier. */
static int report_accept(int id) {
  printf("ACCEPT %d\n", id);
  return fflush(stdout) == 0 ? 0 : -1;
}

/* Report one complete request head the peer received, with its carrier and ordinal. The hex
 * encoding keeps a row on one line, and the byte count lets the check reject a truncated row. */
static int report_request(int accept, int ordinal, const unsigned char *bytes, size_t length) {
  printf("REQUEST %d %d %zu ", accept, ordinal, length);
  for (size_t i = 0; i < length; i++)
    printf("%02x", bytes[i]);
  printf("\n");
  return fflush(stdout) == 0 ? 0 : -1;
}

/* Report every byte read from one carrier. */
static int report_bytes(int accept, long count) {
  printf("BYTES %d %ld\n", accept, count);
  return fflush(stdout) == 0 ? 0 : -1;
}

/* Report that the peer completed its script. */
static int report_done(void) {
  printf("DONE\n");
  return fflush(stdout) == 0 ? 0 : -1;
}

/* Accept one carrier and report its id. */
static int accept_report(int listener, int id, const char *path, int *client) {
  *client = accept(listener, NULL, NULL);
  if (*client < 0) {
    perror("peer: accept");
    return -1;
  }
  if (report_accept(id) != 0)
    return -1;
  if (path != NULL && record_accept(path) != 0)
    return -1;
  return 0;
}

/* A fixed-length response with no `Connection` field, so a completed keep-alive exchange stays
 * eligible for another one on the same carrier. */
static int send_reusable_response(int fd) {
  static const char reply[] = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
  if (send_all(fd, reply, sizeof(reply) - 1) != 0)
    return -1;
  return send_all(fd, fixed_body, sizeof fixed_body);
}

/* Whether the first request line of one head requests `target` with HTTP/1.0 or HTTP/1.1. The head
 * buffer is not NUL-terminated, so every comparison is bounded by the bytes the peer actually
 * read. */
static int request_target_is(const unsigned char *head, size_t length, const char *target) {
  static const char method[] = "GET ";
  static const char version[] = " HTTP/1.";
  size_t method_length = sizeof method - 1;
  size_t version_length = sizeof version - 1;
  size_t target_length = strlen(target);
  if (length < method_length + target_length + version_length + 3)
    return 0;
  if (memcmp(head, method, method_length) != 0)
    return 0;
  if (memcmp(head + method_length, target, target_length) != 0)
    return 0;
  size_t line = method_length + target_length;
  if (memcmp(head + line, version, version_length) != 0)
    return 0;
  return (head[line + version_length] == '0' || head[line + version_length] == '1') &&
         head[line + version_length + 1] == '\r' &&
         head[line + version_length + 2] == '\n';
}

/* A fixed-length response whose five-byte body is selected by the request's path, so a caller's
 * result body names the request row it answers: `/caller-a` gets `first` and `/caller-b` gets
 * `other`. Any other target fails the peer rather than guessing a body. */
static int send_path_selected_response(int fd, const unsigned char *head, size_t length) {
  static const char reply[] = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
  static const char first_body[] = "first";
  static const char other_body[] = "other";
  const char *body;
  if (request_target_is(head, length, "/caller-a"))
    body = first_body;
  else if (request_target_is(head, length, "/caller-b"))
    body = other_body;
  else {
    fprintf(stderr, "peer: the request target has no path-selected body\n");
    return -1;
  }
  if (send_all(fd, reply, sizeof(reply) - 1) != 0)
    return -1;
  return send_all(fd, body, sizeof first_body - 1);
}

/* Report one declared-body request: its declared `Content-Length`, every body byte the carrier
 * supplied through EOF, and the bytes beyond the declaration. A body shorter than its declaration
 * has already reached EOF; one that fills it is answered with the reusable response first, so a
 * caller that ignored the body source still completes, and the remaining bytes are then counted
 * as excess. The received count is the whole body, excess included. */
static int report_declared_body(int client, int accept, const unsigned char *head,
                                size_t head_length) {
  size_t declared = header_content_length(head, head_length);
  if (declared > (size_t)-1 - HEAD_CAP) {
    fprintf(stderr, "peer: the declared body length is too large to report\n");
    return -1;
  }
  size_t capacity = declared + HEAD_CAP;
  unsigned char *body = malloc(capacity == 0 ? 1 : capacity);
  if (body == NULL)
    return -1;
  size_t received = 0;
  if (read_declared_body(client, declared, body, &received) != 0) {
    free(body);
    return -1;
  }
  long excess = 0;
  if (received == declared) {
    (void)send_reusable_response(client);
    unsigned char scratch[512];
    for (;;) {
      ssize_t count = recv(client, scratch, sizeof scratch, 0);
      if (count == 0)
        break;
      if (count < 0) {
        if (errno == EINTR)
          continue;
        free(body);
        fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
        return -1;
      }
      for (ssize_t i = 0; i < count; i++) {
        if (received + (size_t)excess < capacity)
          body[received + (size_t)excess] = scratch[i];
        excess += 1;
      }
    }
  }
  size_t total = received + (size_t)excess;
  size_t stored = total < capacity ? total : capacity;
  printf("BODY %d %zu %zu %ld ", accept, declared, total, excess);
  for (size_t i = 0; i < stored; i++)
    printf("%02x", body[i]);
  printf("\n");
  free(body);
  return fflush(stdout) == 0 ? 0 : -1;
}

/* The raw local control client for the declared-body detector: connect to the peer's loopback
 * port, send one request declaring five bytes with seven body bytes, end the write side, and read
 * the peer's response through EOF. It uses the POSIX socket interface only, with no shell utility
 * and no public network, so the detector's positive control is the same program as the peer. */
static int run_declared_body_client(unsigned port) {
  static const char head[] =
      "POST /control HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 5\r\n\r\n";
  static const unsigned char body[] = {0x43, 0x54, 0x4C, 0x30, 0x31, 0x32, 0x33};
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    perror("peer: socket");
    return -1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons((unsigned short)port);
  if (connect(fd, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("peer: connect");
    close(fd);
    return -1;
  }
  if (send_all(fd, head, sizeof head - 1) != 0 ||
      send_all(fd, body, sizeof body) != 0) {
    fprintf(stderr, "peer: the control request did not reach the peer\n");
    close(fd);
    return -1;
  }
  if (shutdown(fd, SHUT_WR) != 0) {
    perror("peer: shutdown");
    close(fd);
    return -1;
  }
  unsigned char scratch[512];
  for (;;) {
    ssize_t count = recv(fd, scratch, sizeof scratch, 0);
    if (count == 0)
      break;
    if (count < 0) {
      if (errno == EINTR)
        continue;
      perror("peer: recv");
      close(fd);
      return -1;
    }
  }
  close(fd);
  return 0;
}

/* Read the peer's response head one byte at a time, so the last byte read is the head's end and
 * the client's application suffix follows only after it rather than being interleaved with it. */
static int read_head_client(SSL *ssl, unsigned char *buffer, size_t capacity, size_t *length) {
  size_t used = 0;
  while (used < capacity) {
    int received = SSL_read(ssl, buffer + used, 1);
    if (received <= 0)
      return -1;
    used += 1;
    if (used >= 4 && buffer[used - 4] == '\r' && buffer[used - 3] == '\n' &&
        buffer[used - 2] == '\r' && buffer[used - 1] == '\n') {
      *length = used;
      return 0;
    }
  }
  return -1;
}

/* The raw TLS control client for the bounded-prefix drain: connect to the peer's loopback port,
 * verify the peer against the caller's CA at the caller's host name, send one request head with a
 * four-byte body prefix, read and validate the peer's 200 response head, and only then send the
 * known four-byte application suffix and the client's close_notify. It binds no listener and uses
 * no public network, so the drain's positive control is the same program as the peer. */
static int run_tls_prefix_client(unsigned port, const char *ca, const char *host) {
  static const char request[] =
      "POST /control HTTP/1.1\r\nHost: localhost\r\nContent-Length: 8\r\n\r\n";
  static const unsigned char prefix[TLS_PREFIX_BYTES] = {'a', 'b', 'c', 'd'};
  static const unsigned char suffix[] = {'e', 'f', 'g', 'h'};
  unsigned char head[4096];
  size_t head_length = 0;
  SSL_CTX *context = SSL_CTX_new(TLS_client_method());
  if (context == NULL) {
    report_openssl("SSL_CTX_new");
    return -1;
  }
  if (SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION) != 1) {
    report_openssl("SSL_CTX_set_min_proto_version");
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_CTX_load_verify_locations(context, ca, NULL) != 1) {
    report_openssl("SSL_CTX_load_verify_locations");
    SSL_CTX_free(context);
    return -1;
  }
  SSL_CTX_set_verify(context, SSL_VERIFY_PEER, NULL);
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    perror("peer: socket");
    SSL_CTX_free(context);
    return -1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons((unsigned short)port);
  if (connect(fd, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("peer: connect");
    close(fd);
    SSL_CTX_free(context);
    return -1;
  }
  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    report_openssl("SSL_new");
    close(fd);
    SSL_CTX_free(context);
    return -1;
  }
  X509_VERIFY_PARAM *verify = SSL_get0_param(ssl);
  if (verify == NULL || X509_VERIFY_PARAM_set1_host(verify, host, 0) != 1) {
    report_openssl("X509_VERIFY_PARAM_set1_host");
    SSL_free(ssl);
    close(fd);
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_set_tlsext_host_name(ssl, host) != 1) {
    report_openssl("SSL_set_tlsext_host_name");
    SSL_free(ssl);
    close(fd);
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_set_fd(ssl, fd) != 1) {
    report_openssl("SSL_set_fd");
    SSL_free(ssl);
    close(fd);
    SSL_CTX_free(context);
    return -1;
  }
  int status = 0;
  if (SSL_connect(ssl) != 1) {
    report_openssl("SSL_connect");
    status = -1;
  } else if (send_all_tls(ssl, request, sizeof request - 1) != 0 ||
             send_all_tls(ssl, prefix, sizeof prefix) != 0) {
    fprintf(stderr, "peer: the control request did not reach the peer\n");
    status = -1;
  } else if (read_head_client(ssl, head, sizeof head, &head_length) != 0) {
    fprintf(stderr, "peer: the control response head did not arrive\n");
    status = -1;
  } else if (head_length < 13 || memcmp(head, "HTTP/1.1 200 ", 13) != 0) {
    fprintf(stderr, "peer: the control response head is not a 200 response\n");
    status = -1;
  } else if (send_all_tls(ssl, suffix, sizeof suffix) != 0) {
    fprintf(stderr, "peer: the control suffix did not reach the peer\n");
    status = -1;
  } else if (SSL_shutdown(ssl) < 0) {
    report_openssl("SSL_shutdown");
    status = -1;
  }
  if (status != 0)
    SSL_set_quiet_shutdown(ssl, 1);
  SSL_free(ssl);
  close(fd);
  SSL_CTX_free(context);
  return status;
}

/* The structured report modes: the peer prints one `ACCEPT <id>` row per carrier, one
 * `REQUEST <accept> <ordinal> <bytes> <hex>` row per complete request head, one `BYTES <accept>
 * <count>` row with every byte read through EOF, and a closing `DONE` row. */
static int serve_report(int listener, const char *mode, const char *path) {
  unsigned char head[HEAD_CAP];
  size_t length = 0;
  long drained = 0;
  long total = 0;
  int client = -1;
  if (strcmp(mode, "stream-upload") == 0) {
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_exact(client, head, sizeof head, &length) != 0) {
      fprintf(stderr, "peer: the request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, length) != 0)
      return -1;
    if (header_present(head, length, "Transfer-Encoding:")) {
      if (read_chunked_request(client, 1) != 0)
        return -1;
    } else {
      size_t body_length = header_content_length(head, length);
      if (body_length > 0) {
        unsigned char *body = malloc(body_length);
        if (body == NULL || read_exact(client, body, body_length) != 0) {
          free(body);
          fprintf(stderr, "peer: the request body did not arrive\n");
          return -1;
        }
        free(body);
      }
    }
    if (send_reusable_response(client) != 0)
      return -1;
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(1, (long)length + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "declared-body") == 0) {
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_exact(client, head, sizeof head, &length) != 0) {
      fprintf(stderr, "peer: the request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, length) != 0)
      return -1;
    if (report_declared_body(client, 1, head, length) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "request-head") == 0) {
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &length) != 0) {
      fprintf(stderr, "peer: the request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, length) != 0)
      return -1;
    if (send_reusable_response(client) != 0)
      return -1;
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(1, (long)length + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "reuse") == 0) {
    size_t first = 0;
    size_t second = 0;
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &first) != 0) {
      fprintf(stderr, "peer: the first request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, first) != 0)
      return -1;
    if (send_reusable_response(client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &second) != 0) {
      fprintf(stderr, "peer: the second request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 2, head, second) != 0)
      return -1;
    if (send_reusable_response(client) != 0)
      return -1;
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(1, (long)first + (long)second + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "reuse-distinct-response") == 0) {
    size_t first = 0;
    size_t second = 0;
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &first) != 0) {
      fprintf(stderr, "peer: the first request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, first) != 0)
      return -1;
    if (send_path_selected_response(client, head, first) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &second) != 0) {
      fprintf(stderr, "peer: the second request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 2, head, second) != 0)
      return -1;
    if (send_path_selected_response(client, head, second) != 0)
      return -1;
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(1, (long)first + (long)second + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "reuse-close-header") == 0) {
    static const char closing_reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    size_t first = 0;
    size_t second = 0;
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &first) != 0) {
      fprintf(stderr, "peer: the first request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, first) != 0)
      return -1;
    if (send_all(client, closing_reply, sizeof(closing_reply) - 1) != 0 ||
        send_all(client, fixed_body, sizeof fixed_body) != 0)
      return -1;
    if (report_bytes(1, (long)first) != 0)
      return -1;
    close(client);
    client = -1;
    if (accept_report(listener, 2, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &second) != 0) {
      fprintf(stderr, "peer: the second request head did not arrive\n");
      return -1;
    }
    if (report_request(2, 1, head, second) != 0)
      return -1;
    if (send_reusable_response(client) != 0)
      return -1;
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(2, (long)second + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "reuse-close-delimited") == 0) {
    static const char closing_reply[] =
        "HTTP/1.1 200 OK\r\n\r\nclose-delimited";
    size_t first = 0;
    size_t second = 0;
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &first) != 0) {
      fprintf(stderr, "peer: the first request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, first) != 0)
      return -1;
    if (send_all(client, closing_reply, sizeof(closing_reply) - 1) != 0)
      return -1;
    if (report_bytes(1, (long)first) != 0)
      return -1;
    if (shutdown(client, SHUT_WR) != 0) {
      fprintf(stderr, "peer: the closing carrier did not shut down: %s\n", strerror(errno));
      return -1;
    }
    close(client);
    client = -1;
    if (accept_report(listener, 2, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &second) != 0) {
      fprintf(stderr, "peer: the second request head did not arrive\n");
      return -1;
    }
    if (report_request(2, 1, head, second) != 0)
      return -1;
    if (send_reusable_response(client) != 0)
      return -1;
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(2, (long)second + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "guard") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    int complete = 0;
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    complete = read_head_or_eof(client, head, sizeof head, &length);
    if (complete < 0) {
      fprintf(stderr, "peer: the guarded carrier ended with %s\n", strerror(errno));
      return -1;
    }
    total = (long)length;
    if (complete == 1) {
      /* An unexpected request reached the guarded carrier. Answer it immediately so the caller's
       * exchange cannot park waiting for a head, then keep counting through EOF. */
      if (send_all(client, reply, sizeof(reply) - 1) != 0)
        return -1;
    }
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the guarded carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(1, total + drained) != 0)
      return -1;
    return report_done();
  }
  if (strcmp(mode, "hold-count") == 0) {
    static const char reply[] = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
    static const unsigned char partial[] = {0x5A};
    size_t second = 0;
    int complete = 0;
    if (accept_report(listener, 1, path, &client) != 0)
      return -1;
    if (read_head_count(client, head, sizeof head, &length) != 0) {
      fprintf(stderr, "peer: the request head did not arrive\n");
      return -1;
    }
    if (report_request(1, 1, head, length) != 0)
      return -1;
    if (send_all(client, reply, sizeof(reply) - 1) != 0 ||
        send_all(client, partial, sizeof partial) != 0)
      return -1;
    /* The caller must not start a second exchange while the first stream is live. Watch for a
     * second head so a regressed caller is answered rather than parked, and count every byte
     * through EOF either way. */
    complete = read_head_or_eof(client, head, sizeof head, &second);
    if (complete < 0) {
      fprintf(stderr, "peer: the held carrier ended with %s\n", strerror(errno));
      return -1;
    }
    total = (long)length + (long)second;
    if (complete == 1) {
      if (report_request(1, 2, head, second) != 0)
        return -1;
      if (send_reusable_response(client) != 0)
        return -1;
    }
    drained = drain_count(client);
    if (drained < 0) {
      fprintf(stderr, "peer: the held carrier ended with %s\n", strerror(errno));
      return -1;
    }
    if (report_bytes(1, total + drained) != 0)
      return -1;
    return report_done();
  }
  fprintf(stderr, "peer: unknown report mode %s\n", mode);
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
  size_t carried_body = 0;
  int head_status =
      strcmp(mode, "tls-prefix-response") == 0
          ? read_head_tls_prefix(ssl, head, sizeof head, &carried_body)
          : read_head_tls(ssl, head, sizeof head);
  if (head_status != 0) {
    fprintf(stderr, "peer: the request head did not arrive\n");
    SSL_set_quiet_shutdown(ssl, 1);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  if (strcmp(mode, "tls-prefix-response") == 0) {
    /* Read the bounded prefix before answering, then report the prefix and the completed response
     * write so the caller can release its gated source only after the response exists. */
    unsigned char sink[TLS_PREFIX_BYTES];
    size_t total = carried_body < TLS_PREFIX_BYTES ? carried_body : TLS_PREFIX_BYTES;
    while (total < TLS_PREFIX_BYTES) {
      int received =
          SSL_read(ssl, sink + total, (int)(TLS_PREFIX_BYTES - total));
      if (received <= 0)
        break;
      total += (size_t)received;
    }
    printf("PREFIX %zu\n", total);
    fflush(stdout);
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        "5\r\nhello\r\n0\r\nX-Trailer: yes\r\n\r\n";
    if (send_all_tls(ssl, reply, sizeof(reply) - 1) != 0) {
      SSL_set_quiet_shutdown(ssl, 1);
      SSL_free(ssl);
      SSL_CTX_free(context);
      return -1;
    }
    printf("WROTE %zu\n", total);
    fflush(stdout);
    /* Keep the session open and drain application bytes until the client closes, so the report
     * exposes any request-body suffix that arrives after the response head. A clean close is the
     * client's close_notify; a raw transport EOF is accepted as the same bound. The client's close
     * bounds the drain, and any other session error is reported as a failure rather than as a
     * successful zero-byte snapshot. */
    size_t suffix = 0;
    unsigned char drain[256];
    char drain_text[256];
    const char *drain_error = NULL;
    for (;;) {
      int received = SSL_read(ssl, drain, sizeof drain);
      if (received > 0) {
        suffix += (size_t)received;
        continue;
      }
      int reason = SSL_get_error(ssl, received);
      if (reason == SSL_ERROR_ZERO_RETURN)
        break; /* the client's close_notify */
      if (reason == SSL_ERROR_SYSCALL && received == 0)
        break; /* a clean transport EOF */
#ifdef SSL_R_UNEXPECTED_EOF_WHILE_READING
      if (reason == SSL_ERROR_SSL &&
          ERR_GET_LIB(ERR_peek_error()) == ERR_LIB_SSL &&
          ERR_GET_REASON(ERR_peek_error()) == SSL_R_UNEXPECTED_EOF_WHILE_READING) {
        ERR_clear_error();
        break; /* OpenSSL 3 surfaces a raw EOF as this error */
      }
#endif
      unsigned long queued = ERR_peek_error();
      if (queued != 0)
        ERR_error_string_n(queued, drain_text, sizeof drain_text);
      else
        snprintf(drain_text, sizeof drain_text, "SSL_get_error %d", reason);
      drain_error = drain_text;
      break;
    }
    if (drain_error != NULL) {
      printf("SUFFIX ERROR %s\n", drain_error);
      fflush(stdout);
      SSL_set_quiet_shutdown(ssl, 1);
      SSL_free(ssl);
      SSL_CTX_free(context);
      return -1;
    }
    printf("SUFFIX %zu\n", suffix);
    fflush(stdout);
    (void)SSL_shutdown(ssl);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return 0;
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
            "usage: %s normal|chunked|close|hold|stall|trickle|tls|tls-close|tls-truncated|tls-stall|"
            "tls-alpn-h1|tls-alpn-h2|tls-alpn-first|tls-prefix-response [--cert pem --key pem] [--accept-log path]\n"
            "       %s declared-body-client <port>\n"
            "       %s tls-prefix-client <port> --ca pem --host name\n",
            argv[0], argv[0], argv[0]);
    return 2;
  }
  const char *mode = argv[1];
  if (strcmp(mode, "tls-prefix-client") == 0) {
    if (argc < 3) {
      fprintf(stderr, "usage: %s tls-prefix-client <port> --ca pem --host name\n", argv[0]);
      return 2;
    }
    char *end = NULL;
    unsigned long port = strtoul(argv[2], &end, 10);
    if (end == argv[2] || *end != '\0' || port == 0 || port > 65535) {
      fprintf(stderr, "peer: invalid tls-prefix-client port %s\n", argv[2]);
      return 2;
    }
    const char *ca = NULL;
    const char *host = NULL;
    for (int i = 3; i + 1 < argc; i += 2) {
      if (strcmp(argv[i], "--ca") == 0)
        ca = argv[i + 1];
      else if (strcmp(argv[i], "--host") == 0)
        host = argv[i + 1];
      else {
        fprintf(stderr, "peer: unknown argument %s\n", argv[i]);
        return 2;
      }
    }
    if (ca == NULL || host == NULL) {
      fprintf(stderr, "peer: tls-prefix-client requires --ca and --host\n");
      return 2;
    }
    return run_tls_prefix_client((unsigned)port, ca, host) == 0 ? 0 : 1;
  }
  if (strcmp(mode, "declared-body-client") == 0) {
    if (argc != 3) {
      fprintf(stderr, "usage: %s declared-body-client <port>\n", argv[0]);
      return 2;
    }
    char *end = NULL;
    unsigned long port = strtoul(argv[2], &end, 10);
    if (end == argv[2] || *end != '\0' || port == 0 || port > 65535) {
      fprintf(stderr, "peer: invalid declared-body-client port %s\n", argv[2]);
      return 2;
    }
    return run_declared_body_client((unsigned)port) == 0 ? 0 : 1;
  }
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

  if (strcmp(mode, "request-head") == 0 || strcmp(mode, "reuse") == 0 ||
      strcmp(mode, "reuse-distinct-response") == 0 ||
      strcmp(mode, "reuse-close-header") == 0 ||
      strcmp(mode, "reuse-close-delimited") == 0 || strcmp(mode, "guard") == 0 ||
      strcmp(mode, "hold-count") == 0 || strcmp(mode, "stream-upload") == 0 ||
      strcmp(mode, "declared-body") == 0) {
    int status = serve_report(listener, mode, accept_log);
    close(listener);
    return status == 0 ? 0 : 1;
  }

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
