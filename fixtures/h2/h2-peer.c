/*
 * The tracked loopback HTTP/2 fixture peer for the one-stream exchange cases.
 *
 * Usage: h2-peer <mode>
 *
 * The peer binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection,
 * serves the scripted HTTP/2 byte sequence its mode names, and exits. The mode is an argument
 * rather than a property of the request, so a case can assert the request the caller emitted
 * independently of the response the peer scripts.
 *
 * Modes:
 *   healthy                  server SETTINGS, then a 200 HEADERS and DATA response
 *   response-fields          the same, with an obs-text header value, a body, and a trailer
 *   malformed-padded-data    server SETTINGS, then a PADDED DATA frame with an empty payload
 *   unexpected-settings-ack  a SETTINGS acknowledgement as the first server frame, then a
 *                            complete valid response
 *   forbidden-enable-push    initial SETTINGS carrying ENABLE_PUSH, then a complete response
 *   reset-then-response      RST_STREAM for stream 1 with code 8, then a complete response
 *   invalid-hpack-zero-index HEADERS whose block is the single indexed index zero octet
 *   ordered-dynamic-table    insert `x-ordered` incrementally, then reference dynamic index 62
 *   goaway                   GOAWAY with error code 8 and last-stream identifier 1
 *   interleaved-ping         a fragmented 200 head, a valid PING, then the CONTINUATION
 *   two-stream-interleaved   two request HEADERS, then interleaved 200 and 201 responses whose
 *                            DATA frames alternate between the two streams
 *   two-stream-cancel        two request HEADERS and the first stream's 200 head, then wait for
 *                            the client's RST_STREAM for that stream; a late HEADERS block on it
 *                            inserts a dynamic-table entry that the second stream's 201 head
 *                            references before its END_STREAM DATA
 *   two-stream-deadline      two request HEADERS, a 200 and a 201 head, then wait for the
 *                            client's deadline RST_STREAM for the first stream; finish the second
 *                            stream after a late DATA frame for the reset stream
 *   mux-single               one request HEADERS, then a complete 200 response
 *   settings-omit-max-frame  initial SETTINGS advertising MAX_FRAME_SIZE 32,768, then a later
 *                            SETTINGS that omits it after the first acknowledgement; the first
 *                            response follows the update's acknowledgement, and the second
 *                            request is one 16,385-octet HEADERS frame on stream 3, answered
 *                            with a 201 head and `frame-size-preserved`
 *
 * TLS modes take the certificate and key as two further arguments, complete a verified handshake,
 * print `ALPN <protocol>` (or `ALPN none`), and then behave as their mode names:
 *   tls-h2-response          select h2, serve the one-stream 200 head, `hello` body and
 *                            `x-tail: done` trailer
 *   tls-h2-close             select h2, report the ALPN selection, wait for the client to close
 *                            without expecting any application byte, then print `CLOSED <octets>`
 *   tls-h3                   select h3, report the ALPN selection, then wait for the client
 *   tls-h1                   select http/1.1, serve the fixed HTTP/1.1 200 response
 *   tls-no-alpn              select no protocol, report `ALPN none`, serve the fixed HTTP/1.1 200
 *                            response
 *
 * Every connection is served on the calling thread: each case starts one peer instance, runs
 * one exchange, and stops it. The peer never reads a public network interface.
 */

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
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

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

enum {
  FRAME_DATA = 0x0,
  FRAME_HEADERS = 0x1,
  FRAME_RST_STREAM = 0x3,
  FRAME_SETTINGS = 0x4,
  FRAME_PING = 0x6,
  FRAME_GOAWAY = 0x7,
  FRAME_CONTINUATION = 0x9
};

#define FLAG_END_STREAM 0x1
#define FLAG_ACK 0x1
#define FLAG_END_HEADERS 0x4
#define FLAG_PADDED 0x8

static int send_all(int fd, const void *data, size_t length) {
  const unsigned char *bytes = (const unsigned char *)data;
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

static int recv_exact(int fd, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    ssize_t received = recv(fd, buffer + used, length - used, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    if (received == 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

/* Write one frame: the 24-bit payload length, type, flags, the 31-bit stream identifier, then
 * the payload octets. */
static int send_frame(int fd, unsigned type, unsigned flags, uint32_t stream_id,
                      const unsigned char *payload, size_t length) {
  if (length > 0xffffffu)
    return -1;
  unsigned char header[9];
  header[0] = (unsigned char)((length >> 16) & 0xffu);
  header[1] = (unsigned char)((length >> 8) & 0xffu);
  header[2] = (unsigned char)(length & 0xffu);
  header[3] = (unsigned char)type;
  header[4] = (unsigned char)flags;
  header[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  header[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  header[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  header[8] = (unsigned char)(stream_id & 0xffu);
  if (send_all(fd, header, sizeof header) != 0)
    return -1;
  if (length > 0 && send_all(fd, payload, length) != 0)
    return -1;
  return 0;
}

/* Read one frame header and its payload. The payload buffer is heap-allocated and the caller
 * frees it. */
static int read_frame(int fd, unsigned char header[9], unsigned char **payload_out) {
  if (recv_exact(fd, header, 9) != 0)
    return -1;
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  unsigned char *payload = malloc(length == 0 ? 1 : length);
  if (payload == NULL)
    return -1;
  if (length > 0 && recv_exact(fd, payload, length) != 0) {
    free(payload);
    return -1;
  }
  *payload_out = payload;
  return 0;
}

/* Consume the client preface and its SETTINGS frame. */
static int read_client_hello(int fd) {
  unsigned char preface[24];
  if (recv_exact(fd, preface, sizeof preface) != 0)
    return -1;
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (read_frame(fd, header, &payload) != 0)
    return -1;
  free(payload);
  if (header[3] != FRAME_SETTINGS)
    return -1;
  return 0;
}

/* Read frames until the request HEADERS on stream 1 arrives. */
static int await_request(int fd) {
  for (int index = 0; index < 16; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    free(payload);
    if (type == FRAME_HEADERS)
      return 0;
  }
  return -1;
}

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* Read frames until `count` request HEADERS have arrived, recording their stream identifiers in
 * the order the client emitted them. */
static int read_request_ids(int fd, uint32_t *ids, size_t count) {
  size_t found = 0;
  for (int index = 0; index < 64 && found < count; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    if (type == FRAME_HEADERS)
      ids[found++] = frame_stream_id(header);
    free(payload);
  }
  return found == count ? 0 : -1;
}

/* Read frames until the client's RST_STREAM for `stream_id` arrives. */
static int await_reset(int fd, uint32_t stream_id) {
  for (int index = 0; index < 64; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type == FRAME_RST_STREAM && stream == stream_id)
      return 0;
  }
  return -1;
}

/* Send the server's initial SETTINGS naming an explicit MAX_FRAME_SIZE. */
static int send_server_max_frame_size(int fd, uint32_t limit) {
  unsigned char payload[6] = {
    0x00, 0x05,
    (unsigned char)((limit >> 24) & 0xffu),
    (unsigned char)((limit >> 16) & 0xffu),
    (unsigned char)((limit >> 8) & 0xffu),
    (unsigned char)(limit & 0xffu)
  };
  return send_frame(fd, FRAME_SETTINGS, 0, 0, payload, sizeof payload);
}

/* Read frames until one of the client's SETTINGS acknowledgements arrives. */
static int await_settings_ack(int fd) {
  for (int index = 0; index < 64; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    free(payload);
    if (type == FRAME_SETTINGS && (flags & FLAG_ACK))
      return 0;
  }
  return -1;
}

/* Read frames until one further SETTINGS acknowledgement and the first request HEADERS have
 * arrived, recording that request's stream identifier. */
static int await_ack_and_first_request(int fd, uint32_t *stream_id) {
  int saw_request = 0;
  int saw_ack = 0;
  for (int index = 0; index < 64 && !(saw_request && saw_ack); index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type == FRAME_SETTINGS && (flags & FLAG_ACK))
      saw_ack = 1;
    else if (type == FRAME_HEADERS && !saw_request) {
      *stream_id = stream;
      saw_request = 1;
    }
  }
  return saw_request && saw_ack ? 0 : -1;
}

/* Read frames until the caller's next request arrives: one HEADERS frame on `stream_id` whose
 * payload is exactly `length` octets and no larger than the peer's advertised `limit`. */
static int await_second_request(int fd, uint32_t stream_id, size_t length, size_t limit) {
  for (int index = 0; index < 64; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    size_t payload_length =
        ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type != FRAME_HEADERS)
      continue;
    if (stream != stream_id || payload_length != length || payload_length > limit)
      return -1;
    return 0;
  }
  return -1;
}

/* Keep the connection open while the exchange writes its side, so the case observes its own
 * outcome rather than a reset caused by the peer closing early. */
static void drain(int fd) {
  unsigned char sink[4096];
  for (;;) {
    ssize_t received = recv(fd, sink, sizeof sink, 0);
    if (received < 0 && errno == EINTR)
      continue;
    if (received <= 0)
      return;
  }
}

static int send_server_settings(int fd, int enable_push) {
  static const unsigned char push_on[] = {0x00, 0x02, 0x00, 0x00, 0x00, 0x01};
  if (enable_push)
    return send_frame(fd, FRAME_SETTINGS, 0, 0, push_on, sizeof push_on);
  return send_frame(fd, FRAME_SETTINGS, 0, 0, NULL, 0);
}

static int send_ack(int fd) {
  return send_frame(fd, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0);
}

/* A complete valid response: `:status 200` followed by a body that ends the stream. */
static int send_valid_response(int fd) {
  static const unsigned char status_ok[] = {0x88};
  if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, status_ok, sizeof status_ok) != 0)
    return -1;
  return send_frame(fd, FRAME_DATA, FLAG_END_STREAM, 1,
                    (const unsigned char *)"ok", 2);
}

/* The client's one protocol the peer agrees to select, if the client offered it. A client that
 * did not offer it fails the handshake rather than continuing without a protocol. */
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

static int tls_send_all(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = (const unsigned char *)data;
  while (length > 0) {
    int chunk = length > (size_t)INT_MAX ? INT_MAX : (int)length;
    int sent = SSL_write(ssl, bytes, chunk);
    if (sent <= 0)
      return -1;
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int tls_recv_exact(SSL *ssl, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    int chunk = length - used > (size_t)INT_MAX ? INT_MAX : (int)(length - used);
    int received = SSL_read(ssl, buffer + used, chunk);
    if (received <= 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

static int tls_send_frame(SSL *ssl, unsigned type, unsigned flags, uint32_t stream_id,
                          const unsigned char *payload, size_t length) {
  if (length > 0xffffffu)
    return -1;
  unsigned char header[9];
  header[0] = (unsigned char)((length >> 16) & 0xffu);
  header[1] = (unsigned char)((length >> 8) & 0xffu);
  header[2] = (unsigned char)(length & 0xffu);
  header[3] = (unsigned char)type;
  header[4] = (unsigned char)flags;
  header[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  header[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  header[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  header[8] = (unsigned char)(stream_id & 0xffu);
  if (tls_send_all(ssl, header, sizeof header) != 0)
    return -1;
  if (length > 0 && tls_send_all(ssl, payload, length) != 0)
    return -1;
  return 0;
}

static int tls_read_frame(SSL *ssl, unsigned char header[9], unsigned char **payload_out) {
  if (tls_recv_exact(ssl, header, 9) != 0)
    return -1;
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  unsigned char *payload = malloc(length == 0 ? 1 : length);
  if (payload == NULL)
    return -1;
  if (length > 0 && tls_recv_exact(ssl, payload, length) != 0) {
    free(payload);
    return -1;
  }
  *payload_out = payload;
  return 0;
}

/* Consume the client preface and its SETTINGS frame over the decrypted channel. */
static int tls_read_client_hello(SSL *ssl) {
  unsigned char preface[24];
  if (tls_recv_exact(ssl, preface, sizeof preface) != 0)
    return -1;
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (tls_read_frame(ssl, header, &payload) != 0)
    return -1;
  free(payload);
  if (header[3] != FRAME_SETTINGS)
    return -1;
  return 0;
}

/* Read frames until the request HEADERS on stream 1 arrives over the decrypted channel. */
static int tls_await_request(SSL *ssl) {
  for (int index = 0; index < 16; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (tls_read_frame(ssl, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    free(payload);
    if (type == FRAME_HEADERS)
      return 0;
  }
  return -1;
}

/* Read the HTTP/1.x request head up to the empty line that ends it. */
static int tls_read_h1_request(SSL *ssl) {
  size_t used = 0;
  unsigned char buffer[4096];
  while (used + 4 <= sizeof buffer) {
    int received = SSL_read(ssl, buffer + used, (int)(sizeof buffer - used));
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t index = 3; index < used; index++) {
      if (buffer[index - 3] == '\r' && buffer[index - 2] == '\n' &&
          buffer[index - 1] == '\r' && buffer[index] == '\n')
        return 0;
    }
  }
  return -1;
}

/* Read until the client closes, counting the application octets it sent. A handshake refusal
 * leaves the connection open on the client side, so the caller stops the peer rather than
 * waiting here. */
static size_t tls_drain_count(SSL *ssl) {
  unsigned char sink[4096];
  size_t total = 0;
  for (;;) {
    int received = SSL_read(ssl, sink, (int)sizeof sink);
    if (received <= 0)
      return total;
    total += (size_t)received;
  }
}

static SSL_CTX *make_server_context(const char *cert, const char *key) {
  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL) {
    ERR_print_errors_fp(stderr);
    return NULL;
  }
  if (SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_use_certificate_chain_file(context, cert) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  if (SSL_CTX_use_PrivateKey_file(context, key, SSL_FILETYPE_PEM) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  if (SSL_CTX_check_private_key(context) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  return context;
}

/* Serve one TLS connection in `mode`. The certificate is the DNS name `localhost`; the peer
 * binds loopback and never reaches another interface. */
static int serve_tls(int client, const char *mode, const char *cert, const char *key) {
  SSL_CTX *context = make_server_context(cert, key);
  if (context == NULL)
    return -1;
  const char *selection = NULL;
  if (strcmp(mode, "tls-h2-response") == 0 || strcmp(mode, "tls-h2-close") == 0)
    selection = "h2";
  else if (strcmp(mode, "tls-h3") == 0)
    selection = "h3";
  else if (strcmp(mode, "tls-h1") == 0)
    selection = "http/1.1";
  else if (strcmp(mode, "tls-no-alpn") == 0)
    selection = NULL;
  else {
    fprintf(stderr, "h2-peer: unknown TLS mode %s\n", mode);
    SSL_CTX_free(context);
    return -1;
  }
  if (selection != NULL)
    SSL_CTX_set_alpn_select_cb(context, select_alpn, (void *)selection);

  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_set_fd(ssl, client) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_accept(ssl) != 1) {
    fprintf(stderr, "h2-peer: TLS handshake did not complete\n");
    ERR_print_errors_fp(stderr);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }

  const unsigned char *selected = NULL;
  unsigned int selected_length = 0;
  SSL_get0_alpn_selected(ssl, &selected, &selected_length);
  if (selected_length > 0)
    printf("ALPN %.*s\n", (int)selected_length, (const char *)selected);
  else
    printf("ALPN none\n");
  fflush(stdout);

  int result = 0;
  if (strcmp(mode, "tls-h2-response") == 0) {
    /* `:status 200`, then `hello`, then `x-tail: done` ending the stream. */
    static const unsigned char head[] = {0x88};
    static const unsigned char tail[] = {
      0x00, 0x06, 'x', '-', 't', 'a', 'i', 'l', 0x04, 'd', 'o', 'n', 'e'
    };
    if (tls_read_client_hello(ssl) != 0)
      result = -1;
    if (result == 0 && tls_send_frame(ssl, FRAME_SETTINGS, 0, 0, NULL, 0) != 0)
      result = -1;
    if (result == 0 && tls_await_request(ssl) != 0)
      result = -1;
    if (result == 0 &&
        tls_send_frame(ssl, FRAME_HEADERS, FLAG_END_HEADERS, 1, head, sizeof head) != 0)
      result = -1;
    if (result == 0 &&
        tls_send_frame(ssl, FRAME_DATA, 0, 1, (const unsigned char *)"hello", 5) != 0)
      result = -1;
    if (result == 0 &&
        tls_send_frame(ssl, FRAME_HEADERS,
                       FLAG_END_HEADERS | FLAG_END_STREAM, 1, tail, sizeof tail) != 0)
      result = -1;
  } else if (strcmp(mode, "tls-h2-close") == 0) {
    size_t received = tls_drain_count(ssl);
    printf("CLOSED %zu\n", received);
    fflush(stdout);
  } else if (strcmp(mode, "tls-h3") == 0) {
    (void)tls_drain_count(ssl);
  } else {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    if (tls_read_h1_request(ssl) != 0)
      result = -1;
    if (result == 0 && tls_send_all(ssl, reply, sizeof(reply) - 1) != 0)
      result = -1;
    if (result == 0 && tls_send_all(ssl, "hello", 5) != 0)
      result = -1;
    SSL_shutdown(ssl);
  }

  SSL_free(ssl);
  SSL_CTX_free(context);
  return result;
}

static int serve_mode(int fd, const char *mode) {
  if (read_client_hello(fd) != 0)
    return -1;

  if (strcmp(mode, "two-stream-interleaved") == 0 ||
      strcmp(mode, "two-stream-cancel") == 0 ||
      strcmp(mode, "two-stream-deadline") == 0) {
    /* `:status 200` as static index 8, and `:status 201` as a literal without indexing whose
     * name index is 8. */
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
    /* `x: z` as a literal with incremental indexing: the block's only entry, so it is dynamic
     * index 62 once inserted. The name and value are literal, so the block adds no static
     * reference of its own. */
    static const unsigned char late_insert[] = {
      0x40, 0x01, 'x', 0x01, 'z'
    };
    /* `:status 201`, then dynamic index 62: the entry the late block on the reset stream
     * inserted. */
    static const unsigned char head_created_after_insert[] = {
      0x08, 0x03, '2', '0', '1', 0xbe
    };
    uint32_t ids[2] = {0, 0};
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (read_request_ids(fd, ids, 2) != 0)
      return -1;
    if (strcmp(mode, "two-stream-cancel") == 0) {
      /* The first stream's head, then its reset. Once the reset is observed, the late HEADERS
       * block on that stream inserts `x: z` into the connection-wide dynamic table, and only
       * then does the second stream's head reference it. A client that skips decoding a reset
       * stream's late block therefore cannot report the second stream's response. */
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                     head_ok, sizeof head_ok) != 0)
        return -1;
      if (await_reset(fd, ids[0]) != 0)
        return -1;
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                     late_insert, sizeof late_insert) != 0)
        return -1;
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                     head_created_after_insert,
                     sizeof head_created_after_insert) != 0)
        return -1;
      if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                     (const unsigned char *)"alive", 5) != 0)
        return -1;
    } else {
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                     head_ok, sizeof head_ok) != 0)
        return -1;
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                     head_created, sizeof head_created) != 0)
        return -1;
      if (strcmp(mode, "two-stream-interleaved") == 0) {
        /* Three DATA frames across two streams: the second stream completes first. */
        if (send_frame(fd, FRAME_DATA, 0, ids[0],
                       (const unsigned char *)"first-", 6) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                       (const unsigned char *)"second", 6) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[0],
                       (const unsigned char *)"body", 4) != 0)
          return -1;
      } else {
        /* Wait for the client's reset of the first stream, then finish the second. The late
         * DATA frame for the reset stream precedes the surviving stream's completion, so a
         * client that wrongly ends the connection on it cannot report the second stream's
         * response. */
        if (await_reset(fd, ids[0]) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[0],
                       (const unsigned char *)"late", 4) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                       (const unsigned char *)"alive", 5) != 0)
          return -1;
      }
    }
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "mux-single") == 0) {
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (await_request(fd) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "settings-omit-max-frame") == 0) {
    /* MAX_FRAME_SIZE 32,768 in the initial SETTINGS; the later SETTINGS omits it. Each update is
     * acknowledged in turn, and the first response follows the update's acknowledgement, so the
     * caller's first completion orders the update before its large second submission. */
    enum { ADVERTISED_MAX_FRAME_SIZE = 32768, LARGE_REQUEST_HEADERS = 16385 };
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
    uint32_t first_id = 0;
    if (send_server_max_frame_size(fd, ADVERTISED_MAX_FRAME_SIZE) != 0)
      return -1;
    if (await_settings_ack(fd) != 0)
      return -1;
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (await_ack_and_first_request(fd, &first_id) != 0)
      return -1;
    if (first_id != 1)
      return -1;
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, first_id,
                   head_ok, sizeof head_ok) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, first_id,
                   (const unsigned char *)"ready", 5) != 0)
      return -1;
    if (await_second_request(fd, first_id + 2, LARGE_REQUEST_HEADERS,
                             ADVERTISED_MAX_FRAME_SIZE) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, first_id + 2,
                   head_created, sizeof head_created) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, first_id + 2,
                   (const unsigned char *)"frame-size-preserved", 20) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "unexpected-settings-ack") == 0) {
    if (send_ack(fd) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "forbidden-enable-push") == 0) {
    if (send_server_settings(fd, 1) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "malformed-padded-data") == 0) {
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_PADDED, 1, NULL, 0) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  /* Every remaining mode sends its SETTINGS and waits for the request. */
  if (send_server_settings(fd, 0) != 0)
    return -1;
  if (await_request(fd) != 0)
    return -1;

  if (strcmp(mode, "healthy") == 0) {
    if (send_valid_response(fd) != 0)
      return -1;
  } else if (strcmp(mode, "response-fields") == 0) {
    /* `:status 200`, then `x-octet` with the raw obs-text octet 0x80. */
    static const unsigned char head[] = {
      0x88,
      0x00, 0x07, 'x', '-', 'o', 'c', 't', 'e', 't', 0x01, 0x80
    };
    /* `x-tail: done` in the trailing block, ending the stream. */
    static const unsigned char tail[] = {
      0x00, 0x06, 'x', '-', 't', 'a', 'i', 'l', 0x04, 'd', 'o', 'n', 'e'
    };
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, head, sizeof head) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, 0, 1,
                   (const unsigned char *)"hello", 5) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS,
                   FLAG_END_HEADERS | FLAG_END_STREAM, 1,
                   tail, sizeof tail) != 0)
      return -1;
  } else if (strcmp(mode, "reset-then-response") == 0) {
    static const unsigned char reset[] = {0x00, 0x00, 0x00, 0x08};
    if (send_frame(fd, FRAME_RST_STREAM, 0, 1, reset, sizeof reset) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
  } else if (strcmp(mode, "invalid-hpack-zero-index") == 0) {
    static const unsigned char block[] = {0x80};
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1,
                   block, sizeof block) != 0)
      return -1;
  } else if (strcmp(mode, "ordered-dynamic-table") == 0) {
    /* `:status 200`, then `x-ordered: first` added to the dynamic table. */
    static const unsigned char head[] = {
      0x88,
      0x40, 0x09, 'x', '-', 'o', 'r', 'd', 'e', 'r', 'e', 'd',
      0x05, 'f', 'i', 'r', 's', 't'
    };
    /* Dynamic index 62: the newest entry, which is `x-ordered: first`. */
    static const unsigned char tail[] = {0xbe};
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, head, sizeof head) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS,
                   FLAG_END_HEADERS | FLAG_END_STREAM, 1,
                   tail, sizeof tail) != 0)
      return -1;
  } else if (strcmp(mode, "goaway") == 0) {
    static const unsigned char payload[] = {
      0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x08
    };
    if (send_frame(fd, FRAME_GOAWAY, 0, 0, payload, sizeof payload) != 0)
      return -1;
  } else if (strcmp(mode, "interleaved-ping") == 0) {
    /* `:status 200` with END_STREAM set and END_HEADERS clear, so the header block is still
     * open. A valid non-ACK PING follows on stream 0, then the empty CONTINUATION that would
     * end the block; the peer does not wait for the client's PING acknowledgement. */
    static const unsigned char head[] = {0x88};
    static const unsigned char ping_payload[] = {
      'c', '1', '5', '-', 'p', 'i', 'n', 'g'
    };
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_STREAM, 1, head, sizeof head) != 0)
      return -1;
    if (send_frame(fd, FRAME_PING, 0, 0, ping_payload, sizeof ping_payload) != 0)
      return -1;
    if (send_frame(fd, FRAME_CONTINUATION, FLAG_END_HEADERS, 1, NULL, 0) != 0)
      return -1;
  } else {
    return -1;
  }

  drain(fd);
  return 0;
}

int main(int argc, char **argv) {
  int tls_mode = 0;
  if (argc >= 2)
    tls_mode = strncmp(argv[1], "tls-", 4) == 0;
  if ((!tls_mode && argc != 2) || (tls_mode && argc != 4)) {
    fprintf(stderr, "usage: %s <mode> [<cert> <key>]\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("h2-peer: socket");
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
    perror("h2-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("h2-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("h2-peer: getsockname");
    close(listener);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  if (client < 0) {
    if (errno == EINTR)
      client = accept(listener, NULL, NULL);
    if (client < 0) {
      perror("h2-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = tls_mode
      ? serve_tls(client, argv[1], argv[2], argv[3])
      : serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
