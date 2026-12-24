/*
  A strict OpenSSL loopback peer for the verified-TLS HTTP/2 client behavior contract.

  Usage: tls-h2-peer <mode> [--cert <pem>] [--key <pem>]
         tls-h2-peer --plaintext h2c

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, prints `LISTENING` once the
  listener is ready, serves the scripted exchange for its mode, and exits 0 only when every wire
  validation holds (nonzero with a diagnostic otherwise). It reaches no interface other than
  loopback and reads no clock: a `STOP` line on standard input ends the accept loop (after any
  connection already queued on the listener), a `COUNT` line answers `ACCEPT_COUNT <n>`, and a
  `RELEASE <name>` line (`RELEASE ALL` for every name) opens a named deterministic response or
  handshake gate. A held request prints `HELD <conn> <name>` before waiting and
  `GATE_OPEN <conn> <name>` once released; a held handshake prints `HELD_HANDSHAKE 0` and
  `GATE_OPEN 0 handshake`.

  Modes:
    serve-h2                  TLS server selecting ALPN `h2` when offered; HTTP/2 server that
                              answers each request stream with its path-bound 200 body, serving
                              accepted connections concurrently until `STOP`.
    alpn-http11-unoffered     TLS server whose ALPN callback selects `http/1.1` unconditionally
    alpn-h3-unoffered         same, selecting `h3` unconditionally
    alpn-none                 no ALPN selection (callback reports offered list with no selection)
    h1-only                   TLS server offering/selecting only `http/1.1`, answering the HTTP/1.1
                              request head with the path-bound 200 body
    h1-with-h2                TLS server offering `http/1.1` and `h2`, selecting `http/1.1` when
                              the client offers it
    serve-adaptive            TLS server offering both `h2` and `http/1.1` and selecting the first
                              supported protocol in the client's preference order; serves H2
                              multiplexed path-bound 200 bodies or HTTP/1.1 keep-alive requests
                              per connection until `STOP`
    serve-adaptive-h1         same adaptive server preferring `http/1.1` whenever the client
                              offers it, else `h2`
    serve-h1-no-alpn          TLS server selecting no ALPN and reporting `ALPN SELECTED none`,
                              serving HTTP/1.1 requests
    serve-alternating         adaptive server alternating per connection: even connection ids
                              select `h2` when offered, odd ids select `http/1.1` when offered
    serve-h1-multi            multi-connection HTTP/1.1 TLS server selecting `http/1.1` when
                              offered and serving keep-alive requests per accepted connection
                              until `STOP`; deterministic extended paths: `/gate/<name>` holds the
                              response before its head until `RELEASE <name>` (printing `HELD`/
                              `GATE_OPEN`), `/chunked/<tag>` answers chunked `alpha` + `beta`
                              with trailer `x-tail: done`, and `/partial/<tag>` sends an
                              incomplete `partial-` body and waits for the client to close
    serve-hold-handshake      adaptive ALPN selector that accepts one connection, prints
                              `HELD_HANDSHAKE 0`, waits for `RELEASE handshake`, completes the
                              verified TLS handshake, then serves the selected HTTP/2 or HTTP/1.1
                              session (tolerating a client close before any HTTP/2 preface)
    serve-h2-sse              TLS server selecting `h2` when offered, one connection: `/sse`
                              answers 200 with `content-type: text/event-stream`, `x-stream-id:
                              sse`, 1100 DATA frames `data: item-<i>\n\n` (i = 0..1099) and
                              trailers `usage: 12345`, `done: DONE`; if no sibling request has
                              arrived yet it sends the first 64 frames, answers the sibling's
                              path-bound 200 body, then sends the remaining 1036 frames and
                              trailers; other paths get path-bound 200 bodies; prints
                              `SSE_FRAMES 1100`, rejects client DATA and RST_STREAM
    h2-hold                   TLS server selecting `h2` when offered, one connection: paths
                              starting `/hold` answer 200 HEADERS without END_STREAM and stay
                              open; other paths answer path-bound 200 bodies; logs `CLIENT_RST`
                              without requiring one and drains to close
    h2-loss-replacement       TLS server selecting `h2` when offered: connection 0 answers a
                              request with 200 plus DATA `part` without END_STREAM and closes TCP
                              without close_notify; a later connection 1 (accepted if not stopped)
                              records its offered ALPN, selects `h2`, and serves path-bound 200
                              bodies until closed
    h2-reset                  TLS ALPN `h2`; reads two concurrent request HEADERS, sends
                              RST_STREAM code 7 on the first-arrived stream, serves the second its
                              path-bound 200 body, serves further sequential requests, validates
                              no client RST_STREAM arrived on any stream, and drains to close
    h2-goaway                 TLS ALPN `h2`; reads streams 1 and 3 (/below, /above), answers
                              stream 1 with 200 body `below`, sends GOAWAY lastStreamId 1 code
                              11, holds stream 3, waits for connection 0 to close before
                              accepting connection 1, serves /fresh on connection 1, and
                              validates no replay of the held path on either connection
    h2-zero-window            TLS ALPN `h2`; server SETTINGS initial window 0, PING/PING ACK
                              barrier, rejects any client DATA before credit, grants credit in
                              two bounded steps (1024 then 2048), validates the byte-equal request
                              body and END_STREAM on the final DATA, answers 200 `credit-ok`
    h2-signal-cancel          TLS ALPN `h2`; reads two HEADERS, answers the second with 200 body
    h2-signal-deadline        `sibling`, validates exactly one client RST_STREAM with CANCEL code
                              8 on the first stream and none on any other stream
    h2-truncate               TLS ALPN `h2`; answers HEADERS with 200 plus partial DATA `part`
                              without END_STREAM, then closes TCP with no TLS close_notify
    h2-truncate-before-body   reads request HEADERS and closes TCP with no TLS close_notify
    h2-clean-close            answers HEADERS with 200 plus DATA `part` END_STREAM, then a proper
                              TLS close_notify
    h2-nonretaining           TLS ALPN `h2`; serves three sequential requests `/nr-events`,
                              `/nr-reuse`, `/nr-retain` with response fields, empty DATA frames,
                              and trailers over one reusable connection, rejecting client DATA
                              and RST_STREAM
    --plaintext h2c           no TLS; validates the first 24 raw bytes are the HTTP/2 preface,
                              reports zero TLS record bytes, serves path-bound 200 bodies over
                              one reusable connection
*/

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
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
  FRAME_WINDOW_UPDATE = 0x8,
  FRAME_CONTINUATION = 0x9
};

#define FLAG_END_STREAM 0x1
#define FLAG_ACK 0x1
#define FLAG_END_HEADERS 0x4

#define CANCEL_CODE 8u

static const unsigned char client_preface[24] = {
  'P', 'R', 'I', ' ', '*', ' ', 'H', 'T', 'T', 'P', '/', '2', '.', '0',
  '\r', '\n', '\r', '\n', 'S', 'M', '\r', '\n', '\r', '\n'
};

static pthread_mutex_t out_lock = PTHREAD_MUTEX_INITIALIZER;
static int alpn_ex_index = -1;

static void out_line(const char *format, ...) {
  va_list args;
  pthread_mutex_lock(&out_lock);
  va_start(args, format);
  vprintf(format, args);
  va_end(args);
  fflush(stdout);
  pthread_mutex_unlock(&out_lock);
}

static void fail_line(const char *format, ...) {
  va_list args;
  pthread_mutex_lock(&out_lock);
  fprintf(stderr, "tls-h2-peer: ");
  va_start(args, format);
  vfprintf(stderr, format, args);
  va_end(args);
  fprintf(stderr, "\n");
  fflush(stderr);
  pthread_mutex_unlock(&out_lock);
}

/* ---- Named deterministic gates (opened by a stdin `RELEASE <name>` line) ---- */

static pthread_mutex_t gate_lock = PTHREAD_MUTEX_INITIALIZER;
static char gate_names[64][64];
static int gate_name_count = 0;
static int gate_all_released = 0;

static int gate_is_released_locked(const char *name) {
  if (gate_all_released)
    return 1;
  for (int index = 0; index < gate_name_count; index++)
    if (strcmp(gate_names[index], name) == 0)
      return 1;
  return 0;
}

static void gate_release(const char *name) {
  pthread_mutex_lock(&gate_lock);
  if (strcmp(name, "ALL") == 0) {
    gate_all_released = 1;
  } else if (!gate_is_released_locked(name) && gate_name_count < 64) {
    snprintf(gate_names[gate_name_count], sizeof gate_names[gate_name_count], "%s", name);
    gate_name_count++;
  }
  pthread_mutex_unlock(&gate_lock);
}

/* Wait for gate `name` while watching `fd` for a peer FIN/close; returns 1 when released and 0
 * when the connection ended first. */
static int gate_wait_fd(int fd, const char *name) {
  for (;;) {
    pthread_mutex_lock(&gate_lock);
    int released = gate_is_released_locked(name);
    pthread_mutex_unlock(&gate_lock);
    if (released)
      return 1;
    struct pollfd watched;
    watched.fd = fd;
    watched.events = POLLIN | POLLRDHUP;
    watched.revents = 0;
    int ready = poll(&watched, 1, 10);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      return 0;
    }
    if (ready > 0 && (watched.revents & (POLLHUP | POLLERR | POLLRDHUP)) != 0)
      return 0;
  }
}

/* Wait for gate `name` while reading stdin control lines (`RELEASE`, `STOP`, `COUNT`) and
 * watching `fd` for a peer close. Used by a mode whose main thread itself holds the gate, so no
 * other thread is consuming stdin. Returns 1 when released, 0 on STOP or connection end. */
static int gate_wait_stdin_and_fd(int fd, const char *name) {
  for (;;) {
    pthread_mutex_lock(&gate_lock);
    int released = gate_is_released_locked(name);
    pthread_mutex_unlock(&gate_lock);
    if (released)
      return 1;
    struct pollfd watched[2];
    watched[0].fd = 0;
    watched[0].events = POLLIN;
    watched[0].revents = 0;
    watched[1].fd = fd;
    watched[1].events = POLLIN | POLLRDHUP;
    watched[1].revents = 0;
    int ready = poll(watched, 2, 10);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      return 0;
    }
    if (ready == 0)
      continue;
    if ((watched[1].revents & (POLLHUP | POLLERR | POLLRDHUP)) != 0)
      return 0;
    if ((watched[0].revents & (POLLIN | POLLHUP)) != 0) {
      char line[64];
      size_t used = 0;
      while (used + 1 < sizeof line) {
        char byte = 0;
        ssize_t got = read(0, &byte, 1);
        if (got <= 0) {
          if (used == 0)
            return 0;
          break;
        }
        if (byte == '\n')
          break;
        line[used++] = byte;
      }
      line[used] = '\0';
      while (used > 0 && (line[used - 1] == '\r' || line[used - 1] == ' '))
        line[--used] = '\0';
      if (strncmp(line, "STOP", 4) == 0)
        return 0;
      if (strncmp(line, "RELEASE ", 8) == 0)
        gate_release(line + 8);
      else if (strncmp(line, "COUNT", 5) == 0)
        out_line("ACCEPT_COUNT 1\n");
    }
  }
}

/* Accept one loopback connection, or return -1 when standard input delivers a `STOP` line (or
 * closes). A connection already queued on the listener is taken before a control line is
 * handled, so a connection completed before the check asks the peer to stop is never missed. An
 * incoming `COUNT` line answers `ACCEPT_COUNT <n>` and keeps waiting. No clock is read. */
static int accept_or_stop(int listener, int *accepted_count) {
  for (;;) {
    struct pollfd fds[2];
    fds[0].fd = 0;
    fds[0].events = POLLIN;
    fds[0].revents = 0;
    fds[1].fd = listener;
    fds[1].events = POLLIN;
    fds[1].revents = 0;
    int ready = poll(fds, 2, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      perror("tls-h2-peer: poll");
      return -2;
    }
    if ((fds[1].revents & POLLIN) != 0) {
      int fd = accept(listener, NULL, NULL);
      if (fd < 0) {
        if (errno == EINTR)
          continue;
        perror("tls-h2-peer: accept");
        return -2;
      }
      return fd;
    }
    if ((fds[0].revents & (POLLIN | POLLHUP)) != 0) {
      char line[64];
      size_t used = 0;
      while (used + 1 < sizeof line) {
        char byte = 0;
        ssize_t got = read(0, &byte, 1);
        if (got <= 0) {
          if (used == 0)
            return -1;
          break;
        }
        if (byte == '\n')
          break;
        line[used++] = byte;
      }
      line[used] = '\0';
      if (strncmp(line, "STOP", 4) == 0)
        return -1;
      if (strncmp(line, "COUNT", 5) == 0) {
        out_line("ACCEPT_COUNT %d\n", accepted_count != NULL ? *accepted_count : 0);
        continue;
      }
      if (strncmp(line, "RELEASE ", 8) == 0) {
        gate_release(line + 8);
        continue;
      }
    }
  }
}

typedef struct {
  char offered[256];
  char selected[64];
  int conn_id;
} AlpnObs;

/* ---- Socket and TLS transport ---- */

typedef struct {
  int fd;
  SSL *ssl;
  int conn_id;
  int app_bytes;
} Conn;

static int ssl_send_all(SSL *ssl, const unsigned char *bytes, size_t length) {
  while (length > 0) {
    int chunk = length > 16384 ? 16384 : (int)length;
    int sent = SSL_write(ssl, bytes, chunk);
    if (sent <= 0)
      return -1;
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int fd_send_all(int fd, const unsigned char *bytes, size_t length) {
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

static int conn_send_all(Conn *conn, const unsigned char *bytes, size_t length) {
  if (conn->ssl != NULL)
    return ssl_send_all(conn->ssl, bytes, length);
  return fd_send_all(conn->fd, bytes, length);
}

/* Read up to `capacity` decrypted/raw octets. Returns 1 with `*received > 0`, or 0 at end or
 * transport failure. */
static int conn_recv_some(Conn *conn, unsigned char *buffer, size_t capacity, size_t *received) {
  for (;;) {
    if (conn->ssl != NULL) {
      int got = SSL_read(conn->ssl, buffer, capacity > 16384 ? 16384 : (int)capacity);
      if (got > 0) {
        conn->app_bytes += got;
        *received = (size_t)got;
        return 1;
      }
      if (SSL_get_error(conn->ssl, got) == SSL_ERROR_SYSCALL && errno == EINTR)
        continue;
      *received = 0;
      return 0;
    }
    ssize_t got = recv(conn->fd, buffer, capacity, 0);
    if (got > 0) {
      conn->app_bytes += (int)got;
      *received = (size_t)got;
      return 1;
    }
    if (got < 0 && errno == EINTR)
      continue;
    *received = 0;
    return 0;
  }
}

static int conn_recv_exact(Conn *conn, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    size_t got = 0;
    if (!conn_recv_some(conn, buffer + used, length - used, &got))
      return -1;
    used += got;
  }
  return 0;
}

/* Read one HTTP/2 frame header and payload; payload is heap-allocated. */
static int read_frame(Conn *conn, unsigned char header[9], unsigned char **payload_out,
                      size_t *length_out) {
  if (conn_recv_exact(conn, header, 9) != 0)
    return -1;
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  unsigned char *payload = malloc(length == 0 ? 1 : length);
  if (payload == NULL)
    return -1;
  if (length > 0 && conn_recv_exact(conn, payload, length) != 0) {
    free(payload);
    return -1;
  }
  *payload_out = payload;
  if (length_out != NULL)
    *length_out = length;
  return 0;
}

static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

static int append_frame(unsigned char *out, size_t *used, unsigned type, unsigned flags,
                        uint32_t stream_id, const unsigned char *payload, size_t length) {
  if (length > 0xffffffu)
    return -1;
  unsigned char *frame = out + *used;
  frame[0] = (unsigned char)((length >> 16) & 0xffu);
  frame[1] = (unsigned char)((length >> 8) & 0xffu);
  frame[2] = (unsigned char)(length & 0xffu);
  frame[3] = (unsigned char)type;
  frame[4] = (unsigned char)flags;
  frame[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  frame[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  frame[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  frame[8] = (unsigned char)(stream_id & 0xffu);
  if (length > 0)
    memcpy(frame + 9, payload, length);
  *used += 9 + length;
  return 0;
}

/* ---- HPACK path decoding (literal without indexing / indexed static, no Huffman) ---- */

static int read_integer(const unsigned char *block, size_t length, size_t *position,
                        unsigned prefix_bits, size_t *value_out) {
  if (*position >= length)
    return -1;
  unsigned mask = (1u << prefix_bits) - 1u;
  size_t value = block[*position] & mask;
  (*position)++;
  if (value < mask) {
    *value_out = value;
    return 0;
  }
  unsigned shift = 0;
  for (;;) {
    if (*position >= length)
      return -1;
    unsigned char octet = block[(*position)++];
    value += (size_t)(octet & 0x7fu) << shift;
    if ((octet & 0x80u) == 0)
      break;
    shift += 7;
    if (shift > 28)
      return -1;
  }
  *value_out = value;
  return 0;
}

static int read_string(const unsigned char *block, size_t length, size_t *position,
                       const unsigned char **value_out, size_t *value_length_out) {
  if (*position >= length)
    return -1;
  int huffman = (block[*position] & 0x80u) != 0;
  size_t string_length = 0;
  if (read_integer(block, length, position, 7, &string_length) != 0)
    return -1;
  if (string_length > length - *position)
    return -1;
  *value_out = block + *position;
  *value_length_out = string_length;
  *position += string_length;
  return huffman ? -1 : 0;
}

static int copy_literal(char *out, size_t capacity, const unsigned char *bytes, size_t length) {
  if (length + 1 > capacity)
    return -1;
  memcpy(out, bytes, length);
  out[length] = '\0';
  return 0;
}

static int decode_path(const unsigned char *block, size_t length, char *path_out,
                       size_t capacity) {
  size_t position = 0;
  int found = 0;
  while (position < length) {
    unsigned char first = block[position];
    if ((first & 0x80u) != 0) {
      size_t index = 0;
      if (read_integer(block, length, &position, 7, &index) != 0)
        return -1;
      if (index == 4 && !found) {
        if (copy_literal(path_out, capacity, (const unsigned char *)"/", 1) != 0)
          return -1;
        found = 1;
      } else if (index == 5 && !found) {
        const char *indexed = "/index.html";
        if (copy_literal(path_out, capacity, (const unsigned char *)indexed,
                         strlen(indexed)) != 0)
          return -1;
        found = 1;
      }
    } else if ((first & 0x40u) != 0) {
      size_t name_index = 0;
      int is_path;
      if (read_integer(block, length, &position, 6, &name_index) != 0)
        return -1;
      if (name_index == 0) {
        const unsigned char *name_bytes = NULL;
        size_t name_length = 0;
        if (read_string(block, length, &position, &name_bytes, &name_length) != 0)
          return -1;
        is_path = name_length == 5 && memcmp(name_bytes, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value_bytes = NULL;
      size_t value_length = 0;
      if (read_string(block, length, &position, &value_bytes, &value_length) != 0)
        return -1;
      if (is_path && !found && copy_literal(path_out, capacity, value_bytes, value_length) == 0)
        found = 1;
    } else if ((first & 0x20u) != 0) {
      size_t table_size = 0;
      if (read_integer(block, length, &position, 5, &table_size) != 0)
        return -1;
      (void)table_size;
    } else {
      size_t name_index = 0;
      int is_path;
      if (read_integer(block, length, &position, 4, &name_index) != 0)
        return -1;
      if (name_index == 0) {
        const unsigned char *name_bytes = NULL;
        size_t name_length = 0;
        if (read_string(block, length, &position, &name_bytes, &name_length) != 0)
          return -1;
        is_path = name_length == 5 && memcmp(name_bytes, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value_bytes = NULL;
      size_t value_length = 0;
      if (read_string(block, length, &position, &value_bytes, &value_length) != 0)
        return -1;
      if (is_path && !found && copy_literal(path_out, capacity, value_bytes, value_length) == 0)
        found = 1;
    }
  }
  return found ? 0 : -1;
}

/* ---- ALPN callback ---- */

static int offered_has(const unsigned char *in, unsigned int inlen, const char *protocol) {
  size_t target = strlen(protocol);
  size_t pos = 0;
  while (pos < inlen) {
    size_t length = in[pos++];
    if (length > inlen - pos)
      break;
    if (length == target && memcmp(in + pos, protocol, target) == 0)
      return 1;
    pos += length;
  }
  return 0;
}

static void record_offered(AlpnObs *obs, const unsigned char *in, unsigned int inlen) {
  if (obs == NULL)
    return;
  obs->offered[0] = '\0';
  size_t used = 0;
  size_t pos = 0;
  while (pos < inlen) {
    size_t length = in[pos++];
    if (length > inlen - pos)
      break;
    if (used + length + 2 >= sizeof obs->offered)
      break;
    if (used > 0)
      obs->offered[used++] = ',';
    memcpy(obs->offered + used, in + pos, length);
    used += length;
    obs->offered[used] = '\0';
    pos += length;
  }
}

/* The first protocol in the client's offered list that this server supports. */
static const char *first_offered_supported(const unsigned char *in, unsigned int inlen) {
  size_t pos = 0;
  while (pos < inlen) {
    size_t length = in[pos++];
    if (length > inlen - pos)
      break;
    if (length == 2 && memcmp(in + pos, "h2", 2) == 0)
      return "h2";
    if (length == 8 && memcmp(in + pos, "http/1.1", 8) == 0)
      return "http/1.1";
    pos += length;
  }
  return NULL;
}

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  const char *mode = (const char *)arg;
  AlpnObs *obs = (AlpnObs *)SSL_get_ex_data(ssl, alpn_ex_index);
  record_offered(obs, in, inlen);
  const char *choice = NULL;
  if (strcmp(mode, "alpn-http11-unoffered") == 0)
    choice = "http/1.1";
  else if (strcmp(mode, "alpn-h3-unoffered") == 0)
    choice = "h3";
  else if (strcmp(mode, "alpn-none") == 0 || strcmp(mode, "serve-h1-no-alpn") == 0) {
    if (obs != NULL)
      snprintf(obs->selected, sizeof obs->selected, "none");
    return SSL_TLSEXT_ERR_NOACK;
  } else if (strcmp(mode, "serve-adaptive") == 0 ||
             strcmp(mode, "serve-hold-handshake") == 0) {
    choice = first_offered_supported(in, inlen);
  } else if (strcmp(mode, "serve-h1-multi") == 0) {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
  } else if (strcmp(mode, "serve-adaptive-h1") == 0) {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
    else if (offered_has(in, inlen, "h2"))
      choice = "h2";
  } else if (strcmp(mode, "serve-alternating") == 0) {
    int conn_id = obs != NULL ? obs->conn_id : 0;
    if (conn_id % 2 == 0) {
      if (offered_has(in, inlen, "h2"))
        choice = "h2";
      else if (offered_has(in, inlen, "http/1.1"))
        choice = "http/1.1";
    } else {
      if (offered_has(in, inlen, "http/1.1"))
        choice = "http/1.1";
      else if (offered_has(in, inlen, "h2"))
        choice = "h2";
    }
  } else if (strcmp(mode, "h1-only") == 0) {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
  } else if (strcmp(mode, "h1-with-h2") == 0) {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
    else if (offered_has(in, inlen, "h2"))
      choice = "h2";
  } else {
    if (offered_has(in, inlen, "h2"))
      choice = "h2";
  }
  if (choice == NULL) {
    if (obs != NULL)
      snprintf(obs->selected, sizeof obs->selected, "none");
    return SSL_TLSEXT_ERR_NOACK;
  }
  if (obs != NULL)
    snprintf(obs->selected, sizeof obs->selected, "%s", choice);
  *out = (const unsigned char *)choice;
  *outlen = (unsigned char)strlen(choice);
  return SSL_TLSEXT_ERR_OK;
}

/* ---- Per-connection TLS setup ---- */

/* Perform the TLS handshake for `fd`, printing the ACCEPT, ALPN and HANDSHAKE observation lines.
 * Returns 1 when the handshake completed and 0 otherwise (with the Conn still usable for a raw
 * drain of any decrypted bytes). */
static int tls_accept_conn(SSL_CTX *ctx, int fd, int conn_id, const char *mode, Conn *conn,
                          AlpnObs *obs) {
  (void)mode;
  memset(conn, 0, sizeof *conn);
  conn->fd = fd;
  conn->conn_id = conn_id;
  memset(obs, 0, sizeof *obs);
  obs->conn_id = conn_id;
  snprintf(obs->selected, sizeof obs->selected, "none");
  SSL *ssl = SSL_new(ctx);
  if (ssl == NULL) {
    fail_line("SSL_new failed");
    return 0;
  }
  SSL_set_fd(ssl, fd);
  SSL_set_ex_data(ssl, alpn_ex_index, obs);
  conn->ssl = ssl;
  int ok = SSL_accept(ssl) == 1;
  out_line("ACCEPT %d\n", conn_id);
  out_line("ALPN OFFERED %s\n", obs->offered[0] == '\0' ? "-" : obs->offered);
  out_line("ALPN SELECTED %s\n", obs->selected[0] == '\0' ? "none" : obs->selected);
  out_line("HANDSHAKE %s\n", ok ? "ok" : "failed");
  if (!ok) {
    unsigned long error = ERR_get_error();
    char text[256];
    ERR_error_string_n(error, text, sizeof text);
    fail_line("connection %d TLS handshake failed: %s", conn_id, text);
    ERR_clear_error();
  }
  return ok;
}

static void conn_close_tls(Conn *conn, int send_close_notify) {
  if (conn->ssl != NULL) {
    if (send_close_notify)
      SSL_shutdown(conn->ssl);
    SSL_free(conn->ssl);
    conn->ssl = NULL;
  }
  if (conn->fd >= 0) {
    close(conn->fd);
    conn->fd = -1;
  }
}

/* Drain decrypted bytes from a connection that established no HTTP exchange and validate that
 * nothing application-level was sent. Prints APPBYTES, NO_PREFACE, NO_REQUEST, CLOSE. */
static int drain_no_application(Conn *conn) {
  unsigned char buffer[4096];
  int total = 0;
  for (;;) {
    size_t got = 0;
    if (!conn_recv_some(conn, buffer, sizeof buffer, &got))
      break;
    total += (int)got;
  }
  out_line("APPBYTES %d\n", total);
  if (total == 0) {
    out_line("NO_PREFACE\n");
    out_line("NO_REQUEST\n");
  }
  out_line("CLOSE %d\n", conn->conn_id);
  if (total != 0) {
    fail_line("connection %d sent %d decrypted application octets after the refusal point",
              conn->conn_id, total);
    return -1;
  }
  return 0;
}

/* ---- HTTP/2 exchange helpers ---- */

static int send_server_settings(Conn *conn, const unsigned char *payload, size_t length) {
  unsigned char frame[64];
  size_t used = 0;
  if (append_frame(frame, &used, FRAME_SETTINGS, 0, 0, payload, length) != 0)
    return -1;
  return conn_send_all(conn, frame, used);
}

static int send_empty_frame(Conn *conn, unsigned type, unsigned flags, uint32_t stream_id,
                            const unsigned char *payload, size_t length) {
  unsigned char frame[128];
  size_t used = 0;
  if (append_frame(frame, &used, type, flags, stream_id, payload, length) != 0)
    return -1;
  return conn_send_all(conn, frame, used);
}

static int send_headers_data(Conn *conn, uint32_t stream_id, const unsigned char *body,
                             size_t body_length, int end_stream) {
  static const unsigned char status_ok[] = {0x88};
  unsigned char frames[1024];
  size_t used = 0;
  unsigned header_flags = FLAG_END_HEADERS | (body_length == 0 && end_stream ? FLAG_END_STREAM : 0);
  if (append_frame(frames, &used, FRAME_HEADERS, header_flags, stream_id, status_ok,
                   sizeof status_ok) != 0)
    return -1;
  if (body_length > 0) {
    if (append_frame(frames, &used, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0, stream_id,
                     body, body_length) != 0)
      return -1;
  }
  return conn_send_all(conn, frames, used);
}

/* ---- Minimal HPACK response header/trailer encoding (literal without indexing, no Huffman) ---- */

typedef struct {
  const char *name;
  const char *value;
} Field;

static int validate_field(const char *name, const char *value) {
  if (name == NULL || name[0] == '\0')
    return -1;
  for (const char *p = name; *p != '\0'; p++) {
    char c = *p;
    if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
          c == '.'))
      return -1;
  }
  for (const char *p = value; *p != '\0'; p++) {
    unsigned char c = (unsigned char)*p;
    if (c < 0x20 || c >= 0x7f)
      return -1;
  }
  return 0;
}

static int append_hpack_string(unsigned char *out, size_t *used, size_t capacity,
                               const char *text) {
  size_t length = strlen(text);
  if (length >= 127)
    return -1;
  if (*used + 1 + length > capacity)
    return -1;
  out[(*used)++] = (unsigned char)length;
  memcpy(out + *used, text, length);
  *used += length;
  return 0;
}

static int encode_literal_field(unsigned char *out, size_t *used, size_t capacity,
                                const char *name, const char *value) {
  if (validate_field(name, value) != 0)
    return -1;
  if (*used + 1 > capacity)
    return -1;
  out[(*used)++] = 0x00; /* literal without indexing, new name */
  if (append_hpack_string(out, used, capacity, name) != 0)
    return -1;
  if (append_hpack_string(out, used, capacity, value) != 0)
    return -1;
  return 0;
}

static int send_fields_block(Conn *conn, uint32_t stream_id, const Field *fields, size_t count,
                             int include_status, unsigned extra_flags) {
  unsigned char block[4096];
  size_t used = 0;
  if (include_status)
    block[used++] = 0x88; /* indexed static :status 200 */
  for (size_t index = 0; index < count; index++) {
    if (encode_literal_field(block, &used, sizeof block, fields[index].name,
                             fields[index].value) != 0) {
      fail_line("could not encode response field %zu", index);
      return -1;
    }
  }
  unsigned char *frame = malloc(9 + used);
  if (frame == NULL)
    return -1;
  size_t frame_used = 0;
  if (append_frame(frame, &frame_used, FRAME_HEADERS, FLAG_END_HEADERS | extra_flags,
                   stream_id, block, used) != 0) {
    free(frame);
    return -1;
  }
  int result = conn_send_all(conn, frame, frame_used);
  free(frame);
  return result;
}

static int send_headers_fields(Conn *conn, uint32_t stream_id, const Field *fields, size_t count,
                               int end_stream) {
  return send_fields_block(conn, stream_id, fields, count, 1,
                           end_stream ? FLAG_END_STREAM : 0);
}

static int send_trailers_fields(Conn *conn, uint32_t stream_id, const Field *fields,
                                size_t count) {
  return send_fields_block(conn, stream_id, fields, count, 0, FLAG_END_STREAM);
}

static int send_data(Conn *conn, uint32_t stream_id, const unsigned char *bytes, size_t length,
                     int end_stream) {
  unsigned char *frame = malloc(9 + length);
  if (frame == NULL)
    return -1;
  size_t used = 0;
  if (append_frame(frame, &used, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0, stream_id, bytes,
                   length) != 0) {
    free(frame);
    return -1;
  }
  int result = conn_send_all(conn, frame, used);
  free(frame);
  return result;
}

/* Read the client preface and its initial SETTINGS frame, sending the server SETTINGS and ACK. */
static int read_preface_and_settings(Conn *conn, const unsigned char *server_settings,
                                     size_t server_settings_len) {
  unsigned char preface[24];
  if (conn_recv_exact(conn, preface, sizeof preface) != 0) {
    fail_line("connection %d closed before the client preface", conn->conn_id);
    return -1;
  }
  if (memcmp(preface, client_preface, sizeof client_preface) != 0) {
    fail_line("connection %d first 24 decrypted bytes are not the HTTP/2 client preface",
              conn->conn_id);
    return -1;
  }
  out_line("PREFACE\n");
  unsigned char header[9];
  unsigned char *payload = NULL;
  size_t length = 0;
  if (read_frame(conn, header, &payload, &length) != 0) {
    fail_line("connection %d closed before the client SETTINGS", conn->conn_id);
    return -1;
  }
  free(payload);
  if (header[3] != FRAME_SETTINGS || (header[4] & FLAG_ACK) != 0) {
    fail_line("connection %d first frame type %u flags %u is not the client SETTINGS",
              conn->conn_id, (unsigned)header[3], (unsigned)header[4]);
    return -1;
  }
  out_line("CLIENT_SETTINGS\n");
  if (server_settings != NULL) {
    if (send_server_settings(conn, server_settings, server_settings_len) != 0) {
      fail_line("connection %d sending the server SETTINGS failed", conn->conn_id);
      return -1;
    }
  }
  if (send_empty_frame(conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0) != 0) {
    fail_line("connection %d sending the SETTINGS ACK failed", conn->conn_id);
    return -1;
  }
  return 0;
}

/* Send the empty default server SETTINGS right after the handshake (some scripts need settings
 * before they read the client preface). */
static int send_default_settings(Conn *conn) {
  if (send_server_settings(conn, NULL, 0) != 0) {
    fail_line("connection %d sending the server SETTINGS failed", conn->conn_id);
    return -1;
  }
  return 0;
}

static int handle_control_frame(Conn *conn, const unsigned char header[9],
                                const unsigned char *payload, size_t length) {
  if (header[3] == FRAME_SETTINGS && (header[4] & FLAG_ACK) == 0)
    return send_empty_frame(conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0);
  if (header[3] == FRAME_PING && (header[4] & FLAG_ACK) == 0 && length == 8)
    return send_empty_frame(conn, FRAME_PING, FLAG_ACK, 0, payload, 8);
  (void)conn;
  return 0;
}

/* Read the body of a request HEADERS block (and its CONTINUATION frames when split). */
static int read_headers_block(Conn *conn, const unsigned char header[9], unsigned char *payload,
                              size_t length, unsigned char **block_out, size_t *block_len_out) {
  if ((header[4] & FLAG_END_HEADERS) != 0) {
    *block_out = payload;
    *block_len_out = length;
    return 0;
  }
  size_t capacity = 4096;
  unsigned char *block = malloc(capacity);
  if (block == NULL) {
    free(payload);
    return -1;
  }
  size_t used = length;
  if (used > capacity) {
    free(block);
    free(payload);
    return -1;
  }
  memcpy(block, payload, length);
  free(payload);
  for (;;) {
    unsigned char next_header[9];
    unsigned char *next_payload = NULL;
    size_t next_length = 0;
    if (read_frame(conn, next_header, &next_payload, &next_length) != 0) {
      free(block);
      return -1;
    }
    if (next_header[3] != FRAME_CONTINUATION ||
        frame_stream_id(next_header) != frame_stream_id(header)) {
      free(next_payload);
      free(block);
      fail_line("connection %d expected CONTINUATION for stream %u", conn->conn_id,
                frame_stream_id(header));
      return -1;
    }
    while (used + next_length > capacity) {
      capacity *= 2;
      unsigned char *grown = realloc(block, capacity);
      if (grown == NULL) {
        free(next_payload);
        free(block);
        return -1;
      }
      block = grown;
    }
    memcpy(block + used, next_payload, next_length);
    used += next_length;
    int done = (next_header[4] & FLAG_END_HEADERS) != 0;
    free(next_payload);
    if (done)
      break;
  }
  *block_out = block;
  *block_len_out = used;
  return 0;
}

/* Read frames until one request HEADERS block arrives, recording its path and stream id. */
static int read_request_headers(Conn *conn, char *path_out, size_t path_capacity,
                                uint32_t *stream_id_out, unsigned *flags_out) {
  for (int attempt = 0; attempt < 128; attempt++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0) {
      fail_line("connection %d closed while waiting for request HEADERS", conn->conn_id);
      return -1;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        fail_line("connection %d request HEADERS named even or zero stream %u", conn->conn_id,
                  stream_id);
        free(payload);
        return -1;
      }
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection %d reading the HEADERS block failed", conn->conn_id);
        return -1;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn->conn_id,
                  stream_id);
        free(block);
        return -1;
      }
      free(block);
      snprintf(path_out, path_capacity, "%s", path);
      *stream_id_out = stream_id;
      if (flags_out != NULL)
        *flags_out = header[4];
      out_line("REQUEST %d %u %s\n", conn->conn_id, stream_id, path);
      return 0;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = frame_stream_id(header);
      uint32_t code = length >= 4 ? (((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                                     ((uint32_t)payload[2] << 8) | (uint32_t)payload[3]) : 0;
      out_line("CLIENT_RST %u %u\n", stream_id, code);
      free(payload);
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(conn, header, payload, length) != 0) {
        free(payload);
        fail_line("connection %d sending a control frame failed", conn->conn_id);
        return -1;
      }
      free(payload);
      continue;
    }
    fail_line("connection %d unexpected frame type %u before request HEADERS", conn->conn_id,
              type);
    free(payload);
    return -1;
  }
  fail_line("connection %d saw no request HEADERS", conn->conn_id);
  return -1;
}

/* The path-bound response body: the request path without its leading `/`. */
static int path_body(const char *path, char *out, size_t capacity) {
  const char *start = path[0] == '/' ? path + 1 : path;
  size_t length = strlen(start);
  if (capacity <= length)
    return -1;
  memcpy(out, start, length + 1);
  return 0;
}

static int respond_path_bound(Conn *conn, uint32_t stream_id, const char *path) {
  char body[256];
  if (path_body(path, body, sizeof body) != 0)
    return -1;
  return send_headers_data(conn, stream_id, (const unsigned char *)body, strlen(body), 1);
}

/* ---- Mode: serve-h2 (threaded per connection) ---- */

typedef struct {
  SSL_CTX *ctx;
  int fd;
  int conn_id;
  const char *mode;
  int ok;
} ServeArg;

static int serve_h2_connection(SSL_CTX *ctx, int fd, int conn_id, const char *mode) {
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (strcmp(obs.selected, "h2") != 0) {
    fail_line("connection %d selected ALPN %s, expected h2", conn_id, obs.selected);
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (send_default_settings(&conn) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn.app_bytes);
      out_line("CLOSE %d\n", conn_id);
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        fail_line("connection %d request HEADERS named even or zero stream %u", conn_id,
                  stream_id);
        free(payload);
        result = -1;
        break;
      }
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection %d reading the HEADERS block failed", conn_id);
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn_id, stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST %d %u %s\n", conn_id, stream_id, path);
      if (respond_path_bound(&conn, stream_id, path) != 0) {
        fail_line("connection %d sending the response for stream %u failed", conn_id, stream_id);
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        fail_line("connection %d sending a control frame failed", conn_id);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  conn_close_tls(&conn, 1);
  return result;
}

static void *serve_h2_thread(void *argument) {
  ServeArg *arg = (ServeArg *)argument;
  arg->ok = serve_h2_connection(arg->ctx, arg->fd, arg->conn_id, arg->mode) == 0;
  return NULL;
}

/* ---- Mode: refusal drain (ALPN unoffered / none) ---- */

static int serve_refusal(SSL_CTX *ctx, int listener, const char *mode, int conn_id) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  /* Even a completed handshake must carry no application byte: the client refuses the selection
   * or the missing selection before writing its preface. */
  int result = drain_no_application(&conn);
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Mode: HTTP/1.1 preserved route ---- */

/* Growable copy of every decrypted octet received on an HTTP/1.1 connection. */
typedef struct {
  unsigned char *bytes;
  size_t length;
  size_t capacity;
} ByteLog;

static int byte_log_append(ByteLog *log, const unsigned char *bytes, size_t length) {
  if (length > SIZE_MAX - log->length)
    return -1;
  size_t needed = log->length + length;
  if (needed > log->capacity) {
    size_t capacity = log->capacity == 0 ? 1024 : log->capacity;
    while (capacity < needed) {
      if (capacity > SIZE_MAX / 2)
        return -1;
      capacity *= 2;
    }
    unsigned char *grown = realloc(log->bytes, capacity);
    if (grown == NULL)
      return -1;
    log->bytes = grown;
    log->capacity = capacity;
  }
  memcpy(log->bytes + log->length, bytes, length);
  log->length = needed;
  return 0;
}

/* Measure HTTP/2 evidence over the whole decrypted channel received on the HTTP/1.1 route: the
 * 24-byte HTTP/2 client preface anywhere in the stream, plus a frame walked from every frame
 * header in any bytes beyond the HTTP/1.1 request head terminator. Zero means neither appeared;
 * an HTTP/2 preface or any post-head bytes make the count nonzero. */
static size_t measure_h2_frames(const unsigned char *bytes, size_t length, size_t head_end) {
  size_t frames = 0;
  for (size_t index = 0; index + sizeof client_preface <= length; index++) {
    if (memcmp(bytes + index, client_preface, sizeof client_preface) == 0) {
      frames++;
      break;
    }
  }
  if (head_end < length) {
    size_t position = head_end;
    while (position < length) {
      frames++;
      if (length - position < 9)
        break;
      size_t payload = ((size_t)bytes[position] << 16) |
                       ((size_t)bytes[position + 1] << 8) |
                       (size_t)bytes[position + 2];
      if (payload > length - position - 9)
        break;
      position += 9 + payload;
    }
  }
  return frames;
}

static int serve_h1(SSL_CTX *ctx, int listener, const char *mode, int conn_id) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, mode, &conn, &obs)) {
    /* Untrusted-CA phases: a client refusal during the handshake leaves zero application bytes. */
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (strcmp(obs.selected, "http/1.1") != 0) {
    fail_line("connection %d selected ALPN %s, expected http/1.1", conn_id, obs.selected);
    conn_close_tls(&conn, 0);
    return -1;
  }
  ByteLog log = {0};
  unsigned char head[8192];
  size_t used = 0;
  int head_done = 0;
  while (!head_done && used < sizeof head) {
    size_t got = 0;
    if (!conn_recv_some(&conn, head + used, 1, &got))
      break;
    if (byte_log_append(&log, head + used, got) != 0) {
      fail_line("connection %d could not record decrypted bytes", conn_id);
      free(log.bytes);
      conn_close_tls(&conn, 0);
      return -1;
    }
    used += got;
    if (used >= 4 && memcmp(head + used - 4, "\r\n\r\n", 4) == 0)
      head_done = 1;
  }
  size_t head_end = head_done ? used : log.length;
  if (!head_done) {
    size_t frames = measure_h2_frames(log.bytes, log.length, head_end);
    out_line("H2_FRAMES %zu\n", frames);
    if (frames != 0)
      fail_line("connection %d received HTTP/2 evidence on the HTTP/1.1 route (%zu frames)",
                conn_id, frames);
    out_line("APPBYTES %d\n", conn.app_bytes);
    out_line("NO_PREFACE\n");
    out_line("NO_REQUEST\n");
    out_line("CLOSE %d\n", conn_id);
    fail_line("connection %d closed before the HTTP/1.1 request head ended", conn_id);
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (used >= 24 && memcmp(head, client_preface, 24) == 0) {
    out_line("H2_FRAMES %zu\n", measure_h2_frames(log.bytes, log.length, head_end));
    fail_line("connection %d sent an HTTP/2 preface on the HTTP/1.1 route", conn_id);
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  head[used] = '\0';
  char *line_end = strstr((char *)head, "\r\n");
  if (line_end == NULL) {
    fail_line("connection %d request head has no line terminator", conn_id);
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  *line_end = '\0';
  out_line("H1_FIRST_LINE %s\n", (char *)head);
  char host[256];
  host[0] = '\0';
  char *cursor = line_end + 2;
  while (cursor != NULL && *cursor != '\0' && cursor < (char *)head + used) {
    char *next = strstr(cursor, "\r\n");
    if (next != NULL)
      *next = '\0';
    if (strncasecmp(cursor, "Host:", 5) == 0) {
      char *value = cursor + 5;
      while (*value == ' ' || *value == '\t')
        value++;
      snprintf(host, sizeof host, "%s", value);
      break;
    }
    if (next == NULL)
      break;
    cursor = next + 2;
  }
  out_line("H1_HOST %s\n", host);
  /* The request target is the second token of the request line. */
  char method[32];
  char target[256];
  if (sscanf((char *)head, "%31s %255s", method, target) != 2) {
    fail_line("connection %d could not parse the request line %s", conn_id, (char *)head);
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  char body[256];
  if (path_body(target, body, sizeof body) != 0) {
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  char response[1024];
  int response_len = snprintf(response, sizeof response,
    "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nContent-Type: text/plain\r\n\r\n%s",
    strlen(body), body);
  if (response_len <= 0 || (size_t)response_len >= sizeof response ||
      conn_send_all(&conn, (const unsigned char *)response, (size_t)response_len) != 0) {
    fail_line("connection %d sending the HTTP/1.1 response failed", conn_id);
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  unsigned char drain[1024];
  for (;;) {
    size_t got = 0;
    if (!conn_recv_some(&conn, drain, sizeof drain, &got))
      break;
    if (byte_log_append(&log, drain, got) != 0) {
      fail_line("connection %d could not record decrypted bytes", conn_id);
      free(log.bytes);
      conn_close_tls(&conn, 0);
      return -1;
    }
  }
  size_t frames = measure_h2_frames(log.bytes, log.length, head_end);
  out_line("H2_FRAMES %zu\n", frames);
  out_line("APPBYTES %d\n", conn.app_bytes);
  out_line("CLOSE %d\n", conn_id);
  if (frames != 0) {
    fail_line("connection %d received HTTP/2 evidence on the HTTP/1.1 route (%zu frames)",
              conn_id, frames);
    free(log.bytes);
    conn_close_tls(&conn, 0);
    return -1;
  }
  free(log.bytes);
  conn_close_tls(&conn, 0);
  return 0;
}

/* ---- Adaptive / mixed-protocol serving helpers ---- */

static int byte_log_has_preface(const ByteLog *log) {
  if (log == NULL || log->bytes == NULL)
    return 0;
  for (size_t index = 0; index + sizeof client_preface <= log->length; index++) {
    if (memcmp(log->bytes + index, client_preface, sizeof client_preface) == 0)
      return 1;
  }
  return 0;
}

/* Serve one already-handshaked HTTP/2 connection until the client closes or fails. With
 * `tolerant` set, a connection that closes before the client preface is reported cleanly. */
static int adaptive_h2_session(Conn *conn, int conn_id, int tolerant) {
  if (send_default_settings(conn) != 0) {
    if (tolerant) {
      out_line("APPBYTES %d\n", conn->app_bytes);
      out_line("CLOSE %d\n", conn_id);
      return 0;
    }
    return -1;
  }
  if (tolerant) {
    unsigned char first = 0;
    size_t got = 0;
    if (!conn_recv_some(conn, &first, 1, &got)) {
      out_line("APPBYTES %d\n", conn->app_bytes);
      out_line("CLOSE %d\n", conn_id);
      return 0;
    }
    unsigned char preface[24];
    preface[0] = first;
    if (conn_recv_exact(conn, preface + 1, sizeof preface - 1) != 0) {
      out_line("APPBYTES %d\n", conn->app_bytes);
      out_line("CLOSE %d\n", conn_id);
      return 0;
    }
    if (memcmp(preface, client_preface, sizeof client_preface) != 0) {
      fail_line("connection %d first 24 decrypted bytes are not the HTTP/2 client preface",
                conn_id);
      return -1;
    }
    out_line("PREFACE\n");
    unsigned char settings_header[9];
    unsigned char *settings_payload = NULL;
    size_t settings_length = 0;
    if (read_frame(conn, settings_header, &settings_payload, &settings_length) != 0) {
      out_line("APPBYTES %d\n", conn->app_bytes);
      out_line("CLOSE %d\n", conn_id);
      return 0;
    }
    free(settings_payload);
    if (settings_header[3] != FRAME_SETTINGS ||
        (settings_header[4] & FLAG_ACK) != 0) {
      fail_line("connection %d first frame type %u flags %u is not the client SETTINGS",
                conn_id, (unsigned)settings_header[3], (unsigned)settings_header[4]);
      return -1;
    }
    out_line("CLIENT_SETTINGS\n");
    if (send_empty_frame(conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0) != 0) {
      fail_line("connection %d sending the SETTINGS ACK failed", conn_id);
      return -1;
    }
  } else if (read_preface_and_settings(conn, NULL, 0) != 0) {
    return -1;
  }
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn->app_bytes);
      out_line("CLOSE %d\n", conn_id);
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        fail_line("connection %d request HEADERS named even or zero stream %u", conn_id,
                  stream_id);
        free(payload);
        result = -1;
        break;
      }
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection %d reading the HEADERS block failed", conn_id);
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn_id, stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST %d %u %s\n", conn_id, stream_id, path);
      if (respond_path_bound(conn, stream_id, path) != 0) {
        fail_line("connection %d sending the response for stream %u failed", conn_id, stream_id);
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(conn, header, payload, length) != 0) {
        free(payload);
        fail_line("connection %d sending a control frame failed", conn_id);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  return result;
}

/* Finish a scripted HTTP/1.1 session: report frame/application observations and close. */
static int finish_adaptive_h1_session(Conn *conn, int conn_id, ByteLog *log) {
  out_line("H2_FRAMES %d\n", byte_log_has_preface(log));
  out_line("APPBYTES %d\n", conn->app_bytes);
  out_line("CLOSE %d\n", conn_id);
  free(log->bytes);
  return 0;
}

/* Serve sequential HTTP/1.1 requests on one already-handshaked connection until the client
 * closes. Each request head yields its own path-bound 200 response and `H1_FIRST_LINE` record.
 * With `extended` set, `/gate/<name>` holds the response until `RELEASE <name>`,
 * `/chunked/<tag>` sends chunked `alpha` + `beta` with trailer `x-tail: done`, and
 * `/partial/<tag>` sends an incomplete `partial-` body and waits for the client to close. */
static int adaptive_h1_session(Conn *conn, int conn_id, int extended) {
  ByteLog log = {0};
  int first_request = 1;
  for (;;) {
    unsigned char head[8192];
    size_t used = 0;
    int head_done = 0;
    while (!head_done && used < sizeof head) {
      size_t got = 0;
      if (!conn_recv_some(conn, head + used, 1, &got))
        break;
      if (byte_log_append(&log, head + used, got) != 0) {
        fail_line("connection %d could not record decrypted bytes", conn_id);
        free(log.bytes);
        return -1;
      }
      used += got;
      if (used >= 4 && memcmp(head + used - 4, "\r\n\r\n", 4) == 0)
        head_done = 1;
    }
    if (!head_done) {
      if (used == 0)
        break;
      out_line("H2_FRAMES %d\n", byte_log_has_preface(&log));
      out_line("APPBYTES %d\n", conn->app_bytes);
      out_line("CLOSE %d\n", conn_id);
      fail_line("connection %d closed before the HTTP/1.1 request head ended", conn_id);
      free(log.bytes);
      return -1;
    }
    if (first_request) {
      if (used >= 24 && memcmp(head, client_preface, 24) == 0) {
        fail_line("connection %d sent an HTTP/2 preface on the HTTP/1.1 route", conn_id);
        free(log.bytes);
        return -1;
      }
      first_request = 0;
    }
    head[used] = '\0';
    char *line_end = strstr((char *)head, "\r\n");
    if (line_end == NULL) {
      fail_line("connection %d request head has no line terminator", conn_id);
      free(log.bytes);
      return -1;
    }
    *line_end = '\0';
    out_line("H1_FIRST_LINE %s\n", (char *)head);
    char host[256];
    host[0] = '\0';
    char *cursor = line_end + 2;
    while (cursor != NULL && *cursor != '\0' && cursor < (char *)head + used) {
      char *next = strstr(cursor, "\r\n");
      if (next != NULL)
        *next = '\0';
      if (strncasecmp(cursor, "Host:", 5) == 0) {
        char *value = cursor + 5;
        while (*value == ' ' || *value == '\t')
          value++;
        snprintf(host, sizeof host, "%s", value);
        break;
      }
      if (next == NULL)
        break;
      cursor = next + 2;
    }
    out_line("H1_HOST %s\n", host);
    char method[32];
    char target[256];
    if (sscanf((char *)head, "%31s %255s", method, target) != 2) {
      fail_line("connection %d could not parse the request line %s", conn_id, (char *)head);
      free(log.bytes);
      return -1;
    }
    if (extended && strncmp(target, "/gate/", 6) == 0) {
      const char *gate = target + 6;
      out_line("HELD %d %s\n", conn_id, gate);
      if (!gate_wait_fd(conn->fd, gate))
        return finish_adaptive_h1_session(conn, conn_id, &log);
      out_line("GATE_OPEN %d %s\n", conn_id, gate);
    }
    if (extended && strncmp(target, "/chunked/", 9) == 0) {
      static const char chunked_response[] =
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n"
        "Trailer: x-tail\r\n\r\n"
        "5\r\nalpha\r\n4\r\nbeta\r\n0\r\nx-tail: done\r\n\r\n";
      if (conn_send_all(conn, (const unsigned char *)chunked_response,
                        sizeof chunked_response - 1) != 0) {
        fail_line("connection %d sending the chunked response failed", conn_id);
        free(log.bytes);
        return -1;
      }
      continue;
    }
    if (extended && strncmp(target, "/partial/", 9) == 0) {
      static const char partial_response[] =
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 100\r\n\r\npartial-";
      if (conn_send_all(conn, (const unsigned char *)partial_response,
                        sizeof partial_response - 1) != 0) {
        fail_line("connection %d sending the partial response failed", conn_id);
        free(log.bytes);
        return -1;
      }
      continue;
    }
    char body[256];
    if (path_body(target, body, sizeof body) != 0) {
      free(log.bytes);
      return -1;
    }
    char response[1024];
    int response_len = snprintf(response, sizeof response,
      "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nContent-Type: text/plain\r\n\r\n%s",
      strlen(body), body);
    if (response_len <= 0 || (size_t)response_len >= sizeof response ||
        conn_send_all(conn, (const unsigned char *)response, (size_t)response_len) != 0) {
      fail_line("connection %d sending the HTTP/1.1 response failed", conn_id);
      free(log.bytes);
      return -1;
    }
  }
  return finish_adaptive_h1_session(conn, conn_id, &log);
}

static int serve_adaptive_connection(SSL_CTX *ctx, int fd, int conn_id, const char *mode) {
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (strcmp(mode, "serve-h1-multi") == 0) {
    if (strcmp(obs.selected, "http/1.1") != 0) {
      fail_line("connection %d selected ALPN %s, expected http/1.1", conn_id, obs.selected);
      conn_close_tls(&conn, 0);
      return -1;
    }
    int result = adaptive_h1_session(&conn, conn_id, 1);
    conn_close_tls(&conn, 1);
    return result;
  }
  int selected_h2 = strcmp(obs.selected, "h2") == 0;
  if (strcmp(mode, "serve-h1-no-alpn") == 0 && strcmp(obs.selected, "none") != 0) {
    fail_line("connection %d selected ALPN %s, expected none", conn_id, obs.selected);
    conn_close_tls(&conn, 0);
    return -1;
  }
  int result;
  if (selected_h2) {
    result = adaptive_h2_session(&conn, conn_id, 0);
  } else {
    if (strcmp(obs.selected, "http/1.1") != 0 && strcmp(obs.selected, "none") != 0) {
      fail_line("connection %d selected ALPN %s, expected http/1.1 or none", conn_id,
                obs.selected);
      conn_close_tls(&conn, 0);
      return -1;
    }
    result = adaptive_h1_session(&conn, conn_id, 0);
  }
  conn_close_tls(&conn, 1);
  return result;
}

static void *serve_adaptive_thread(void *argument) {
  ServeArg *arg = (ServeArg *)argument;
  arg->ok = serve_adaptive_connection(arg->ctx, arg->fd, arg->conn_id, arg->mode) == 0;
  return NULL;
}

static int serve_adaptive_loop(SSL_CTX *ctx, int listener, const char *mode) {
  pthread_t threads[16];
  ServeArg *args[16] = {0};
  int thread_count = 0;
  int accepted_count = 0;
  int result = 0;
  for (int conn_id = 0; conn_id < 16; conn_id++) {
    int fd = accept_or_stop(listener, &accepted_count);
    if (fd == -1)
      break;
    if (fd < 0) {
      result = -1;
      break;
    }
    ServeArg *arg = malloc(sizeof *arg);
    if (arg == NULL) {
      close(fd);
      result = -1;
      break;
    }
    arg->ctx = ctx;
    arg->fd = fd;
    arg->conn_id = conn_id;
    arg->mode = mode;
    arg->ok = 0;
    if (pthread_create(&threads[thread_count], NULL, serve_adaptive_thread, arg) != 0) {
      free(arg);
      close(fd);
      result = -1;
      break;
    }
    args[thread_count] = arg;
    thread_count++;
    accepted_count++;
  }
  for (int index = 0; index < thread_count; index++) {
    pthread_join(threads[index], NULL);
    if (!args[index]->ok) {
      fail_line("connection %d failed its wire validation", args[index]->conn_id);
      result = -1;
    }
    free(args[index]);
    args[index] = NULL;
  }
  return result;
}

/* ---- Mode: h2-reset ---- */

static int serve_h2_reset(SSL_CTX *ctx, int listener, const char *mode, int conn_id) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (send_default_settings(&conn) != 0 || read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  char path_a[256], path_b[256];
  uint32_t first = 0, second = 0;
  unsigned flags_a = 0, flags_b = 0;
  if (read_request_headers(&conn, path_a, sizeof path_a, &first, &flags_a) != 0 ||
      read_request_headers(&conn, path_b, sizeof path_b, &second, &flags_b) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (first == second) {
    fail_line("connection %d saw duplicate stream id %u", conn_id, first);
    conn_close_tls(&conn, 0);
    return -1;
  }
  unsigned char reset_payload[4] = {0, 0, 0, 7};
  if (send_empty_frame(&conn, FRAME_RST_STREAM, 0, first, reset_payload, 4) != 0) {
    fail_line("connection %d sending RST_STREAM on stream %u failed", conn_id, first);
    conn_close_tls(&conn, 0);
    return -1;
  }
  out_line("RST_SENT %u 7\n", first);
  if (respond_path_bound(&conn, second, path_b) != 0) {
    fail_line("connection %d sending the sibling response failed", conn_id);
    conn_close_tls(&conn, 0);
    return -1;
  }
  int result = 0;
  int client_rst = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection %d reading a later HEADERS block failed", conn_id);
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode a later :path", conn_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      if (stream_id == first || stream_id == second) {
        fail_line("connection %d received a second HEADERS on stream %u", conn_id, stream_id);
        result = -1;
        break;
      }
      out_line("REQUEST %d %u %s\n", conn_id, stream_id, path);
      if (respond_path_bound(&conn, stream_id, path) != 0) {
        fail_line("connection %d sending the later response failed", conn_id);
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = frame_stream_id(header);
      uint32_t code = length >= 4 ? (((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                                     ((uint32_t)payload[2] << 8) | (uint32_t)payload[3]) : 0;
      out_line("CLIENT_RST %u %u\n", stream_id, code);
      client_rst = 1;
      free(payload);
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  if (!client_rst)
    out_line("CLIENT_RST none\n");
  else {
    fail_line("connection %d received a client RST_STREAM during the reset phase", conn_id);
    result = -1;
  }
  out_line("APPBYTES %d\n", conn.app_bytes);
  out_line("CLOSE %d\n", conn_id);
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Mode: h2-goaway ---- */

static int serve_h2_goaway(SSL_CTX *ctx, int listener, const char *mode) {
  /* Connection 0: streams 1 and 3, answer 1, GOAWAY last=1 code=11, hold 3, drain to close. */
  int accepted = 0;
  int fd0 = accept_or_stop(listener, &accepted);
  if (fd0 == -1)
    return 0;
  if (fd0 < 0)
    return -1;
  Conn conn0;
  AlpnObs obs0;
  if (!tls_accept_conn(ctx, fd0, 0, mode, &conn0, &obs0)) {
    int result = drain_no_application(&conn0);
    conn_close_tls(&conn0, 0);
    return result;
  }
  if (send_default_settings(&conn0) != 0 || read_preface_and_settings(&conn0, NULL, 0) != 0) {
    conn_close_tls(&conn0, 0);
    return -1;
  }
  char path1[256], path3[256];
  uint32_t id1 = 0, id3 = 0;
  if (read_request_headers(&conn0, path1, sizeof path1, &id1, NULL) != 0 ||
      read_request_headers(&conn0, path3, sizeof path3, &id3, NULL) != 0) {
    conn_close_tls(&conn0, 0);
    return -1;
  }
  if (id1 != 1 || id3 != 3) {
    fail_line("connection 0 streams were %u and %u, expected 1 and 3", id1, id3);
    conn_close_tls(&conn0, 0);
    return -1;
  }
  if (strcmp(path1, "/below") != 0 || strcmp(path3, "/above") != 0) {
    fail_line("connection 0 paths were %s and %s, expected /below and /above", path1, path3);
    conn_close_tls(&conn0, 0);
    return -1;
  }
  static const unsigned char body_below[] = "below";
  if (send_headers_data(&conn0, 1, body_below, sizeof body_below - 1, 1) != 0) {
    fail_line("connection 0 sending the below response failed");
    conn_close_tls(&conn0, 0);
    return -1;
  }
  unsigned char goaway[8] = {0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0b};
  if (send_empty_frame(&conn0, FRAME_GOAWAY, 0, 0, goaway, 8) != 0) {
    fail_line("connection 0 sending GOAWAY failed");
    conn_close_tls(&conn0, 0);
    return -1;
  }
  out_line("GOAWAY_SENT 1 11\n");
  int result = 0;
  int replay = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn0, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      fail_line("connection 0 received request HEADERS after GOAWAY");
      replay = 1;
      free(payload);
      break;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn0, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
    }
    free(payload);
  }
  out_line("CLOSE 0\n");
  conn_close_tls(&conn0, 1);
  if (replay || result != 0)
    return -1;

  /* Connection 1: replacement after connection 0 closed, fresh path only. */
  accepted = 1;
  int fd1 = accept_or_stop(listener, &accepted);
  if (fd1 == -1)
    return 0;
  if (fd1 < 0)
    return -1;
  Conn conn1;
  AlpnObs obs1;
  if (!tls_accept_conn(ctx, fd1, 1, mode, &conn1, &obs1)) {
    int drained = drain_no_application(&conn1);
    conn_close_tls(&conn1, 0);
    return drained;
  }
  if (send_default_settings(&conn1) != 0 || read_preface_and_settings(&conn1, NULL, 0) != 0) {
    conn_close_tls(&conn1, 0);
    return -1;
  }
  char fresh_path[256];
  uint32_t fresh_id = 0;
  if (read_request_headers(&conn1, fresh_path, sizeof fresh_path, &fresh_id, NULL) != 0) {
    conn_close_tls(&conn1, 0);
    return -1;
  }
  if (strcmp(fresh_path, "/fresh") != 0) {
    fail_line("connection 1 first path was %s, expected /fresh", fresh_path);
    conn_close_tls(&conn1, 0);
    return -1;
  }
  static const unsigned char body_fresh[] = "fresh";
  if (send_headers_data(&conn1, fresh_id, body_fresh, sizeof body_fresh - 1, 1) != 0) {
    fail_line("connection 1 sending the fresh response failed");
    conn_close_tls(&conn1, 0);
    return -1;
  }
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn1, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      fail_line("connection 1 received an additional request HEADERS after /fresh");
      free(payload);
      result = -1;
      break;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn1, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
    }
    free(payload);
  }
  out_line("APPBYTES %d\n", conn1.app_bytes);
  out_line("CLOSE 1\n");
  conn_close_tls(&conn1, 1);
  return result;
}

/* ---- Mode: h2-zero-window ---- */

static int serve_h2_zero_window(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  /* Server SETTINGS: INITIAL_WINDOW_SIZE (id 4) = 0. */
  static const unsigned char zero_settings[6] = {0x00, 0x04, 0x00, 0x00, 0x00, 0x00};
  if (send_server_settings(&conn, zero_settings, sizeof zero_settings) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  char upload_path[256];
  uint32_t upload_id = 0;
  if (read_request_headers(&conn, upload_path, sizeof upload_path, &upload_id, NULL) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  /* PING barrier: send a PING and wait for its ACK; any client DATA before credit is a
   * violation. */
  static const unsigned char ping_data[8] = {'c', 'r', 'e', 'd', 'i', 't', '0', '1'};
  if (send_empty_frame(&conn, FRAME_PING, 0, 0, ping_data, 8) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  int ping_acked = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      fail_line("connection closed before the PING ACK");
      conn_close_tls(&conn, 0);
      return -1;
    }
    unsigned type = header[3];
    if (type == FRAME_DATA) {
      fail_line("client sent DATA before the peer granted flow-control credit");
      free(payload);
      conn_close_tls(&conn, 0);
      return -1;
    }
    if (type == FRAME_PING && (header[4] & FLAG_ACK) != 0 && length == 8 &&
        memcmp(payload, ping_data, 8) == 0) {
      ping_acked = 1;
      free(payload);
      break;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        conn_close_tls(&conn, 0);
        return -1;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  if (!ping_acked) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  out_line("PING_ACK\n");
  /* Grant 1024, then after it is spent grant the remaining 2048. */
  unsigned char update[4] = {0x00, 0x00, 0x04, 0x00};
  if (send_empty_frame(&conn, FRAME_WINDOW_UPDATE, 0, upload_id, update, 4) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  out_line("CREDIT 1024\n");
  long outstanding = 1024;
  int second_granted = 0;
  size_t total = 0;
  unsigned char body[4096];
  int ended = 0;
  int result = 0;
  while (!ended) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      fail_line("connection closed before the upload body completed (%zu octets)", total);
      conn_close_tls(&conn, 0);
      return -1;
    }
    unsigned type = header[3];
    if (type == FRAME_DATA) {
      if ((long)length > outstanding) {
        fail_line("client sent %zu DATA octets with only %ld credit outstanding", length,
                  outstanding);
        free(payload);
        result = -1;
        break;
      }
      if (total + length > 3072) {
        fail_line("client sent more than the 3072-octet upload body");
        free(payload);
        result = -1;
        break;
      }
      memcpy(body + total, payload, length);
      total += length;
      outstanding -= (long)length;
      int end_stream = (header[4] & FLAG_END_STREAM) != 0;
      free(payload);
      if (end_stream) {
        if (total != 3072) {
          fail_line("client ended the upload after %zu octets, expected 3072", total);
          result = -1;
          break;
        }
        if (outstanding != 0) {
          fail_line("upload ended with %ld credit outstanding", outstanding);
          result = -1;
          break;
        }
        ended = 1;
        break;
      }
      if (outstanding == 0 && total < 3072 && !second_granted) {
        unsigned char update2[4] = {0x00, 0x00, 0x08, 0x00};
        if (send_empty_frame(&conn, FRAME_WINDOW_UPDATE, 0, upload_id, update2, 4) != 0) {
          fail_line("sending the second credit grant failed");
          result = -1;
          break;
        }
        out_line("CREDIT 2048\n");
        outstanding += 2048;
        second_granted = 1;
      }
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      fail_line("client reset the upload stream");
      free(payload);
      result = -1;
      break;
    }
    free(payload);
  }
  if (result == 0) {
    /* Byte-equal body: 1024 `A`, 1024 `B`, 1024 `C`. */
    int matches = 1;
    for (size_t i = 0; i < 3072; i++) {
      unsigned char expected = i < 1024 ? 'A' : (i < 2048 ? 'B' : 'C');
      if (body[i] != expected) {
        matches = 0;
        break;
      }
    }
    if (!matches) {
      fail_line("upload body bytes did not equal the three A/B/C pieces in order");
      result = -1;
    } else {
      out_line("BODY_OK 3072\n");
      static const unsigned char response[] = "credit-ok";
      if (send_headers_data(&conn, upload_id, response, sizeof response - 1, 1) != 0) {
        fail_line("sending the credit-ok response failed");
        result = -1;
      }
    }
  }
  if (result == 0) {
    for (;;) {
      unsigned char header[9];
      unsigned char *payload = NULL;
      size_t length = 0;
      if (read_frame(&conn, header, &payload, &length) != 0)
        break;
      unsigned type = header[3];
      if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
        if (handle_control_frame(&conn, header, payload, length) != 0) {
          free(payload);
          result = -1;
          break;
        }
      }
      free(payload);
    }
  }
  out_line("APPBYTES %d\n", conn.app_bytes);
  out_line("CLOSE 0\n");
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Modes: h2-signal-cancel / h2-signal-deadline ---- */

static int serve_h2_signal(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (send_default_settings(&conn) != 0 || read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  char path_a[256], path_b[256];
  uint32_t first = 0, second = 0;
  if (read_request_headers(&conn, path_a, sizeof path_a, &first, NULL) != 0 ||
      read_request_headers(&conn, path_b, sizeof path_b, &second, NULL) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  static const unsigned char body_sibling[] = "sibling";
  if (send_headers_data(&conn, second, body_sibling, sizeof body_sibling - 1, 1) != 0) {
    fail_line("sending the sibling response failed");
    conn_close_tls(&conn, 0);
    return -1;
  }
  int validated = 0;
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      if (!validated) {
        fail_line("client closed before sending RST_STREAM CANCEL on stream %u", first);
        result = -1;
      }
      break;
    }
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    if (type == FRAME_RST_STREAM) {
      if (stream_id != first) {
        fail_line("RST_STREAM on stream %u, expected the signaled stream %u", stream_id, first);
        free(payload);
        result = -1;
        break;
      }
      if (validated) {
        fail_line("second RST_STREAM on signaled stream %u", stream_id);
        free(payload);
        result = -1;
        break;
      }
      if (length != 4) {
        fail_line("RST_STREAM on stream %u carried %zu octets, expected 4", stream_id, length);
        free(payload);
        result = -1;
        break;
      }
      uint32_t code = ((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                      ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
      if (code != CANCEL_CODE) {
        fail_line("RST_STREAM on stream %u carried code %u, expected CANCEL %u", stream_id, code,
                  CANCEL_CODE);
        free(payload);
        result = -1;
        break;
      }
      out_line("RST_CLIENT %u %u\n", stream_id, code);
      validated = 1;
    } else if (type == FRAME_DATA) {
      fail_line("unexpected client DATA on stream %u", stream_id);
      free(payload);
      result = -1;
      break;
    } else if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
    }
    free(payload);
  }
  if (validated)
    out_line("RST_VALIDATED %u\n", first);
  out_line("APPBYTES %d\n", conn.app_bytes);
  out_line("CLOSE 0\n");
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Mode: h2-nonretaining ---- */

static int serve_h2_nonretaining(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (strcmp(obs.selected, "h2") != 0) {
    fail_line("connection 0 selected ALPN %s, expected h2", obs.selected);
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (send_default_settings(&conn) != 0 || read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  static const Field events_headers[] = {
    {"content-type", "text/event-stream"},
    {"x-stream-id", "nr-events"}
  };
  static const Field events_trailers[] = {
    {"x-checksum", "nr-sum"},
    {"x-tail", "done"}
  };
  static const Field reuse_headers[] = {
    {"content-type", "text/plain"},
    {"x-stream-id", "nr-reuse"}
  };
  static const Field retain_headers[] = {
    {"content-type", "text/plain"},
    {"x-stream-id", "nr-retain"}
  };
  static const Field retain_trailers[] = {
    {"x-tail", "retained"}
  };
  static const char *expected_paths[3] = {"/nr-events", "/nr-reuse", "/nr-retain"};
  int seen = 0;
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn.app_bytes);
      out_line("CLOSE 0\n");
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_DATA) {
      fail_line("connection 0 received unexpected client DATA on stream %u", frame_stream_id(header));
      free(payload);
      result = -1;
      break;
    }
    if (type == FRAME_RST_STREAM) {
      fail_line("connection 0 received unexpected client RST_STREAM on stream %u",
                frame_stream_id(header));
      free(payload);
      result = -1;
      break;
    }
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        fail_line("connection 0 request HEADERS named even or zero stream %u", stream_id);
        free(payload);
        result = -1;
        break;
      }
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection 0 reading the HEADERS block failed");
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection 0 could not decode the :path of stream %u", stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST 0 %u %s\n", stream_id, path);
      if (seen >= 3 || strcmp(path, expected_paths[seen]) != 0) {
        fail_line("connection 0 request %d was %s, expected %s", seen, path,
                  seen < 3 ? expected_paths[seen] : "<none>");
        result = -1;
        break;
      }
      int send_result = 0;
      if (strcmp(path, "/nr-events") == 0) {
        send_result = send_headers_fields(&conn, stream_id, events_headers,
            sizeof events_headers / sizeof events_headers[0], 0)
          || send_data(&conn, stream_id, (const unsigned char *)"alpha", 5, 0)
          || send_data(&conn, stream_id, (const unsigned char *)"", 0, 0)
          || send_data(&conn, stream_id, (const unsigned char *)"beta", 4, 0)
          || send_trailers_fields(&conn, stream_id, events_trailers,
               sizeof events_trailers / sizeof events_trailers[0]);
      } else if (strcmp(path, "/nr-reuse") == 0) {
        send_result = send_headers_fields(&conn, stream_id, reuse_headers, 2, 0)
          || send_data(&conn, stream_id, (const unsigned char *)"reuse-body", 10, 1);
      } else {
        send_result = send_headers_fields(&conn, stream_id, retain_headers, 2, 0)
          || send_data(&conn, stream_id, (const unsigned char *)"ret-", 4, 0)
          || send_data(&conn, stream_id, (const unsigned char *)"", 0, 0)
          || send_data(&conn, stream_id, (const unsigned char *)"ain", 3, 0)
          || send_trailers_fields(&conn, stream_id, retain_trailers, 1);
      }
      if (send_result != 0) {
        fail_line("connection 0 sending the %s response failed", path);
        result = -1;
        break;
      }
      seen++;
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  if (result == 0 && seen != 3) {
    fail_line("connection 0 observed %d of 3 expected paths", seen);
    result = -1;
  }
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Modes: h2-truncate, h2-truncate-before-body, h2-clean-close ---- */

static int serve_h2_ending(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (send_default_settings(&conn) != 0 || read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  char path[256];
  uint32_t stream_id = 0;
  if (read_request_headers(&conn, path, sizeof path, &stream_id, NULL) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (strcmp(mode, "h2-truncate-before-body") == 0) {
    out_line("TRUNCATE_BEFORE_BODY\n");
    /* Quiet close: no TLS close_notify. */
    SSL_set_quiet_shutdown(conn.ssl, 1);
    conn_close_tls(&conn, 0);
    out_line("CLOSE 0\n");
    return 0;
  }
  static const unsigned char body_part[] = "part";
  int end_stream = strcmp(mode, "h2-clean-close") == 0;
  if (strcmp(mode, "h2-clean-close") == 0) {
    /* HEADERS 200 + DATA part with END_STREAM. */
    if (send_headers_data(&conn, stream_id, body_part, sizeof body_part - 1, 1) != 0) {
      fail_line("sending the clean response failed");
      conn_close_tls(&conn, 0);
      return -1;
    }
    out_line("RESPONSE 200 part END_STREAM\n");
    /* Proper TLS close_notify, then observe the client close. */
    SSL_shutdown(conn.ssl);
    out_line("CLOSE_NOTIFY_SENT\n");
    unsigned char drain[1024];
    for (;;) {
      size_t got = 0;
      if (!conn_recv_some(&conn, drain, sizeof drain, &got))
        break;
    }
    out_line("APPBYTES %d\n", conn.app_bytes);
    out_line("CLOSE 0\n");
    conn_close_tls(&conn, 0);
    return 0;
  }
  /* h2-truncate: HEADERS 200 + DATA part without END_STREAM. */
  if (send_headers_data(&conn, stream_id, body_part, sizeof body_part - 1, 0) != 0) {
    fail_line("sending the truncated response failed");
    conn_close_tls(&conn, 0);
    return -1;
  }
  out_line("RESPONSE 200 part %s\n", end_stream ? "END_STREAM" : "NO_END_STREAM");
  (void)end_stream;
  /* Quiet TCP close: no TLS close_notify. */
  SSL_set_quiet_shutdown(conn.ssl, 1);
  conn_close_tls(&conn, 0);
  out_line("CLOSE 0\n");
  return 0;
}

/* ---- Mode: serve-hold-handshake ---- */

static int serve_hold_handshake(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  out_line("HELD_HANDSHAKE 0\n");
  if (!gate_wait_stdin_and_fd(fd, "handshake")) {
    close(fd);
    return 0;
  }
  out_line("GATE_OPEN 0 handshake\n");
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  int result;
  if (strcmp(obs.selected, "h2") == 0) {
    result = adaptive_h2_session(&conn, 0, 1);
  } else if (strcmp(obs.selected, "http/1.1") == 0 || strcmp(obs.selected, "none") == 0) {
    result = adaptive_h1_session(&conn, 0, 0);
  } else {
    fail_line("connection 0 selected ALPN %s, expected h2 or http/1.1", obs.selected);
    result = -1;
  }
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Mode: serve-h2-sse ---- */

#define SSE_FRAME_COUNT 1100
#define SSE_INITIAL_FRAMES 64

static int send_sse_frame(Conn *conn, uint32_t stream_id, size_t index) {
  char payload[64];
  int length = snprintf(payload, sizeof payload, "data: item-%zu\n\n", index);
  if (length <= 0 || (size_t)length >= sizeof payload)
    return -1;
  return send_data(conn, stream_id, (const unsigned char *)payload, (size_t)length, 0);
}

static int serve_h2_sse(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (strcmp(obs.selected, "h2") != 0) {
    fail_line("connection 0 selected ALPN %s, expected h2", obs.selected);
    conn_close_tls(&conn, 0);
    return -1;
  }
  if (send_default_settings(&conn) != 0 || read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  static const Field sse_headers[] = {
    {"content-type", "text/event-stream"},
    {"x-stream-id", "sse"}
  };
  static const Field sse_trailers[] = {
    {"usage", "12345"},
    {"done", "DONE"}
  };
  int sibling_seen = 0;
  int sse_started = 0;
  int sent_all = 0;
  uint32_t sse_stream = 0;
  size_t next_frame = 0;
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn.app_bytes);
      out_line("CLOSE 0\n");
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_DATA) {
      fail_line("connection 0 received unexpected client DATA on stream %u", frame_stream_id(header));
      free(payload);
      result = -1;
      break;
    }
    if (type == FRAME_RST_STREAM) {
      fail_line("connection 0 received unexpected client RST_STREAM on stream %u",
                frame_stream_id(header));
      free(payload);
      result = -1;
      break;
    }
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        fail_line("connection 0 request HEADERS named even or zero stream %u", stream_id);
        free(payload);
        result = -1;
        break;
      }
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection 0 reading the HEADERS block failed");
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection 0 could not decode the :path of stream %u", stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST 0 %u %s\n", stream_id, path);
      if (strcmp(path, "/sse") == 0) {
        if (sse_started) {
          fail_line("connection 0 received a second /sse request on stream %u", stream_id);
          result = -1;
          break;
        }
        if (send_headers_fields(&conn, stream_id, sse_headers,
              sizeof sse_headers / sizeof sse_headers[0], 0) != 0) {
          fail_line("connection 0 sending the SSE head failed");
          result = -1;
          break;
        }
        sse_started = 1;
        sse_stream = stream_id;
        size_t initial = sibling_seen ? SSE_FRAME_COUNT : SSE_INITIAL_FRAMES;
        while (next_frame < initial && next_frame < SSE_FRAME_COUNT) {
          if (send_sse_frame(&conn, sse_stream, next_frame) != 0) {
            fail_line("connection 0 sending SSE frame %zu failed", next_frame);
            result = -1;
            break;
          }
          next_frame++;
        }
        if (result != 0)
          break;
        if (next_frame == SSE_FRAME_COUNT) {
          if (send_trailers_fields(&conn, sse_stream, sse_trailers,
                sizeof sse_trailers / sizeof sse_trailers[0]) != 0) {
            fail_line("connection 0 sending SSE trailers failed");
            result = -1;
            break;
          }
          sent_all = 1;
          out_line("SSE_FRAMES %d\n", SSE_FRAME_COUNT);
        }
        continue;
      }
      if (!sibling_seen)
        sibling_seen = 1;
      if (respond_path_bound(&conn, stream_id, path) != 0) {
        fail_line("connection 0 sending the %s response failed", path);
        result = -1;
        break;
      }
      if (sse_started && !sent_all && next_frame > 0) {
        while (next_frame < SSE_FRAME_COUNT) {
          if (send_sse_frame(&conn, sse_stream, next_frame) != 0) {
            fail_line("connection 0 sending SSE frame %zu failed", next_frame);
            result = -1;
            break;
          }
          next_frame++;
        }
        if (result != 0)
          break;
        if (send_trailers_fields(&conn, sse_stream, sse_trailers,
              sizeof sse_trailers / sizeof sse_trailers[0]) != 0) {
          fail_line("connection 0 sending SSE trailers failed");
          result = -1;
          break;
        }
        sent_all = 1;
        out_line("SSE_FRAMES %d\n", SSE_FRAME_COUNT);
      }
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        fail_line("connection 0 sending a control frame failed");
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  if (result == 0 && sse_started && !sent_all) {
    fail_line("connection 0 closed before the SSE stream completed (%zu of %d frames)",
              next_frame, SSE_FRAME_COUNT);
    result = -1;
  }
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Mode: h2-hold ---- */

static int serve_h2_hold(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, 0, mode, &conn, &obs)) {
    int result = drain_no_application(&conn);
    conn_close_tls(&conn, 0);
    return result;
  }
  if (send_default_settings(&conn) != 0 || read_preface_and_settings(&conn, NULL, 0) != 0) {
    conn_close_tls(&conn, 0);
    return -1;
  }
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn.app_bytes);
      out_line("CLOSE 0\n");
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection 0 reading a HEADERS block failed");
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection 0 could not decode a :path");
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST 0 %u %s\n", stream_id, path);
      if (strncmp(path, "/hold", 5) == 0) {
        if (send_headers_fields(&conn, stream_id, NULL, 0, 0) != 0) {
          fail_line("connection 0 sending the held head failed");
          result = -1;
          break;
        }
      } else if (respond_path_bound(&conn, stream_id, path) != 0) {
        fail_line("connection 0 sending the %s response failed", path);
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = frame_stream_id(header);
      uint32_t code = length >= 4 ? (((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                                     ((uint32_t)payload[2] << 8) | (uint32_t)payload[3]) : 0;
      out_line("CLIENT_RST %u %u\n", stream_id, code);
      free(payload);
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Mode: h2-loss-replacement ---- */

static int serve_h2_loss_replacement(SSL_CTX *ctx, int listener, const char *mode) {
  int accepted = 0;
  int fd0 = accept_or_stop(listener, &accepted);
  if (fd0 == -1)
    return 0;
  if (fd0 < 0)
    return -1;
  Conn conn0;
  AlpnObs obs0;
  if (!tls_accept_conn(ctx, fd0, 0, mode, &conn0, &obs0)) {
    int result = drain_no_application(&conn0);
    conn_close_tls(&conn0, 0);
    return result;
  }
  if (send_default_settings(&conn0) != 0 ||
      read_preface_and_settings(&conn0, NULL, 0) != 0) {
    conn_close_tls(&conn0, 0);
    return -1;
  }
  char path[256];
  uint32_t stream_id = 0;
  if (read_request_headers(&conn0, path, sizeof path, &stream_id, NULL) != 0) {
    conn_close_tls(&conn0, 0);
    return -1;
  }
  static const unsigned char body_part[] = "part";
  if (send_headers_data(&conn0, stream_id, body_part, sizeof body_part - 1, 0) != 0) {
    fail_line("connection 0 sending the partial response failed");
    conn_close_tls(&conn0, 0);
    return -1;
  }
  out_line("RESPONSE 200 part NO_END_STREAM\n");
  SSL_set_quiet_shutdown(conn0.ssl, 1);
  conn_close_tls(&conn0, 0);
  out_line("CLOSE 0\n");

  accepted = 1;
  int fd1 = accept_or_stop(listener, &accepted);
  if (fd1 == -1)
    return 0;
  if (fd1 < 0)
    return -1;
  Conn conn1;
  AlpnObs obs1;
  if (!tls_accept_conn(ctx, fd1, 1, mode, &conn1, &obs1)) {
    int result = drain_no_application(&conn1);
    conn_close_tls(&conn1, 0);
    return result;
  }
  if (strcmp(obs1.selected, "h2") != 0) {
    fail_line("connection 1 selected ALPN %s, expected h2", obs1.selected);
    conn_close_tls(&conn1, 0);
    return -1;
  }
  if (send_default_settings(&conn1) != 0 ||
      read_preface_and_settings(&conn1, NULL, 0) != 0) {
    conn_close_tls(&conn1, 0);
    return -1;
  }
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn1, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn1.app_bytes);
      out_line("CLOSE 1\n");
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t next_stream = frame_stream_id(header);
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn1, header, payload, length, &block, &block_len) != 0) {
        fail_line("connection 1 reading a HEADERS block failed");
        result = -1;
        break;
      }
      char next_path[256];
      if (decode_path(block, block_len, next_path, sizeof next_path) != 0) {
        fail_line("connection 1 could not decode a :path");
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST 1 %u %s\n", next_stream, next_path);
      if (respond_path_bound(&conn1, next_stream, next_path) != 0) {
        fail_line("connection 1 sending the %s response failed", next_path);
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn1, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    free(payload);
  }
  conn_close_tls(&conn1, 1);
  return result;
}

/* ---- Mode: --plaintext h2c ---- */

static int serve_plaintext_h2c(int listener) {
  int accepted = 0;
  int fd = accept_or_stop(listener, &accepted);
  if (fd == -1)
    return 0;
  if (fd < 0)
    return -1;
  Conn conn;
  memset(&conn, 0, sizeof conn);
  conn.fd = fd;
  conn.conn_id = 0;
  out_line("ACCEPT 0\n");
  out_line("TLS none\n");
  out_line("ALPN OFFERED -\n");
  out_line("ALPN SELECTED none\n");
  out_line("HANDSHAKE ok\n");
  out_line("TLS_RECORD_BYTES 0\n");
  if (send_default_settings(&conn) != 0)
    return -1;
  if (read_preface_and_settings(&conn, NULL, 0) != 0)
    return -1;
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&conn, header, &payload, &length) != 0) {
      out_line("APPBYTES %d\n", conn.app_bytes);
      out_line("CLOSE 0\n");
      break;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      uint32_t stream_id = frame_stream_id(header);
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(&conn, header, payload, length, &block, &block_len) != 0) {
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("plaintext h2c peer could not decode a :path");
        free(block);
        result = -1;
        break;
      }
      free(block);
      out_line("REQUEST 0 %u %s\n", stream_id, path);
      if (respond_path_bound(&conn, stream_id, path) != 0) {
        fail_line("plaintext h2c peer sending a response failed");
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (handle_control_frame(&conn, header, payload, length) != 0) {
        free(payload);
        result = -1;
        break;
      }
    }
    free(payload);
  }
  if (conn.fd >= 0)
    close(conn.fd);
  return result;
}

/* ---- Main ---- */

static SSL_CTX *make_tls_context(const char *cert, const char *key, const char *mode) {
  SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
  if (ctx == NULL) {
    fail_line("SSL_CTX_new failed");
    return NULL;
  }
  if (SSL_CTX_use_certificate_file(ctx, cert, SSL_FILETYPE_PEM) != 1 ||
      SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1) {
    fail_line("could not load the certificate/key pair");
    SSL_CTX_free(ctx);
    return NULL;
  }
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select_cb, (void *)mode);
  return ctx;
}

int main(int argc, char **argv) {
  const char *mode = NULL;
  const char *cert = NULL;
  const char *key = NULL;
  int plaintext = 0;
  for (int index = 1; index < argc; index++) {
    if (strcmp(argv[index], "--cert") == 0 && index + 1 < argc)
      cert = argv[++index];
    else if (strcmp(argv[index], "--key") == 0 && index + 1 < argc)
      key = argv[++index];
    else if (strcmp(argv[index], "--plaintext") == 0 && index + 1 < argc) {
      plaintext = 1;
      mode = argv[++index];
    } else if (mode == NULL)
      mode = argv[index];
    else {
      fail_line("unexpected argument %s", argv[index]);
      return 2;
    }
  }
  if (mode == NULL) {
    fail_line("usage: tls-h2-peer <mode> [--cert <pem>] [--key <pem>]");
    return 2;
  }
  if (plaintext) {
    if (strcmp(mode, "h2c") != 0) {
      fail_line("plaintext mode must be h2c");
      return 2;
    }
  } else if (cert == NULL || key == NULL) {
    fail_line("TLS modes require --cert and --key");
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);
  alpn_ex_index = SSL_get_ex_new_index(0, NULL, NULL, NULL, NULL);
  if (alpn_ex_index < 0) {
    fail_line("SSL_get_ex_new_index failed");
    return 1;
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("tls-h2-peer: socket");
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
    perror("tls-h2-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 16) != 0) {
    perror("tls-h2-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("tls-h2-peer: getsockname");
    close(listener);
    return 1;
  }
  out_line("PORT %u\n", (unsigned)ntohs(address.sin_port));
  out_line("LISTENING\n");

  int result = 0;
  if (plaintext) {
    result = serve_plaintext_h2c(listener);
    close(listener);
    if (result == 0)
      out_line("DONE\n");
    return result == 0 ? 0 : 1;
  }

  SSL_CTX *ctx = make_tls_context(cert, key, mode);
  if (ctx == NULL) {
    close(listener);
    return 1;
  }

  if (strcmp(mode, "serve-h2") == 0) {
    pthread_t threads[16];
    ServeArg *args[16] = {0};
    int thread_count = 0;
    int accepted_count = 0;
    for (int conn_id = 0; conn_id < 16; conn_id++) {
      int fd = accept_or_stop(listener, &accepted_count);
      if (fd == -1)
        break;
      if (fd < 0) {
        result = -1;
        break;
      }
      ServeArg *arg = malloc(sizeof *arg);
      if (arg == NULL) {
        close(fd);
        result = -1;
        break;
      }
      arg->ctx = ctx;
      arg->fd = fd;
      arg->conn_id = conn_id;
      arg->mode = mode;
      arg->ok = 0;
      if (pthread_create(&threads[thread_count], NULL, serve_h2_thread, arg) != 0) {
        free(arg);
        close(fd);
        result = -1;
        break;
      }
      args[thread_count] = arg;
      thread_count++;
      accepted_count++;
    }
    for (int index = 0; index < thread_count; index++) {
      pthread_join(threads[index], NULL);
      if (!args[index]->ok) {
        fail_line("connection %d failed its wire validation", args[index]->conn_id);
        result = -1;
      }
      free(args[index]);
      args[index] = NULL;
    }
  } else if (strcmp(mode, "alpn-http11-unoffered") == 0 ||
             strcmp(mode, "alpn-h3-unoffered") == 0 ||
             strcmp(mode, "alpn-none") == 0) {
    result = serve_refusal(ctx, listener, mode, 0);
  } else if (strcmp(mode, "h1-only") == 0 || strcmp(mode, "h1-with-h2") == 0) {
    result = serve_h1(ctx, listener, mode, 0);
  } else if (strcmp(mode, "serve-adaptive") == 0 || strcmp(mode, "serve-adaptive-h1") == 0 ||
             strcmp(mode, "serve-h1-no-alpn") == 0 || strcmp(mode, "serve-alternating") == 0 ||
             strcmp(mode, "serve-h1-multi") == 0) {
    result = serve_adaptive_loop(ctx, listener, mode);
  } else if (strcmp(mode, "serve-hold-handshake") == 0) {
    result = serve_hold_handshake(ctx, listener, mode);
  } else if (strcmp(mode, "serve-h2-sse") == 0) {
    result = serve_h2_sse(ctx, listener, mode);
  } else if (strcmp(mode, "h2-hold") == 0) {
    result = serve_h2_hold(ctx, listener, mode);
  } else if (strcmp(mode, "h2-loss-replacement") == 0) {
    result = serve_h2_loss_replacement(ctx, listener, mode);
  } else if (strcmp(mode, "h2-reset") == 0) {
    result = serve_h2_reset(ctx, listener, mode, 0);
  } else if (strcmp(mode, "h2-goaway") == 0) {
    result = serve_h2_goaway(ctx, listener, mode);
  } else if (strcmp(mode, "h2-zero-window") == 0) {
    result = serve_h2_zero_window(ctx, listener, mode);
  } else if (strcmp(mode, "h2-signal-cancel") == 0 ||
             strcmp(mode, "h2-signal-deadline") == 0) {
    result = serve_h2_signal(ctx, listener, mode);
  } else if (strcmp(mode, "h2-nonretaining") == 0) {
    result = serve_h2_nonretaining(ctx, listener, mode);
  } else if (strcmp(mode, "h2-truncate") == 0 ||
             strcmp(mode, "h2-truncate-before-body") == 0 ||
             strcmp(mode, "h2-clean-close") == 0) {
    result = serve_h2_ending(ctx, listener, mode);
  } else {
    fail_line("unknown mode %s", mode);
    result = -1;
  }
  close(listener);
  SSL_CTX_free(ctx);
  if (result == 0)
    out_line("DONE\n");
  return result == 0 ? 0 : 1;
}
