/*
 * Loopback TLS peer for the mixed HTTP/2 and HTTP/1.1 client receive-window benchmark.
 *
 * Usage: http2-mixed-peer --alpn <h2|http/1.1> --cert <path> --key <path>
 *          [--large-bytes <n>] [--chunk-bytes <n>]
 *
 * Binds 127.0.0.1 on an ephemeral port, prints `PORT <n>` and `LISTENING` on stdout and serves
 * every accepted TLS connection on a detached thread. The TLS ALPN callback selects exactly the
 * configured protocol from the client's offered list (TLS >= 1.2), so the same peer serves the
 * `.negotiate` H2 route (`--alpn h2`) or the H1 fallback route (`--alpn http/1.1`).
 *
 * HTTP/2 mode reads the client preface, sends the default empty server SETTINGS and acknowledges
 * the client SETTINGS; it parses the client's SETTINGS_INITIAL_WINDOW_SIZE (adjusting every live
 * stream's send window by the delta and refusing values above 2^31 - 1), connection and stream
 * WINDOW_UPDATE credit (refusing zero and overflowing increments), answers PING with PING ACK,
 * and cancels a stream on RST_STREAM. Request HEADERS are decoded by a minimal HPACK path decoder
 * matching the client's literal-without-indexing, raw-string header encoding; the path selects
 * the response size. Responses advertise Content-Length and stream DATA in <= --chunk-bytes
 * (<= 16384) frames generated on the fly as byte i = i % 251 without allocating the body, never
 * exceeding the connection or per-stream send window; the scheduler resumes blocked streams on
 * WINDOW_UPDATE and round-robins across streams so one blocked stream cannot stall siblings.
 *
 * HTTP/1.1 mode parses each request head, answers HTTP/1.1 200 OK with Content-Length and the
 * same path-selected deterministic body on the same keep-alive connection, and repeats for
 * sequential requests until the client closes.
 *
 * Routes:
 *   /blob/page          4096
 *   /blob/large         --large-bytes (default 16777216)
 *   /cosmos/manifest100 81920
 *   /cosmos/manifest500 184320
 *   /cosmos/slice       1048576
 *   /cosmos/title       204800
 *   /cosmos/point       3072
 *   /cosmos/body        400
 * Unknown paths receive 404 with an empty body.
 *
 * Diagnostics on stderr: one `peer accept <n>` line per accepted connection, `peer connection
 * <n> closed`, protocol refusal lines, and on shutdown `peer summary accepts=<n> max_active=<n>
 * h2_streams=<n> h1_requests=<n> bytes=<n>`. Loopback 127.0.0.1 only; no public network.
 */
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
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
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define FRAME_DATA 0x0
#define FRAME_HEADERS 0x1
#define FRAME_RST_STREAM 0x3
#define FRAME_SETTINGS 0x4
#define FRAME_PING 0x6
#define FRAME_GOAWAY 0x7
#define FRAME_WINDOW_UPDATE 0x8
#define FRAME_CONTINUATION 0x9
#define FLAG_END_STREAM 0x1
#define FLAG_ACK 0x1
#define FLAG_END_HEADERS 0x4
#define ERROR_FLOW_CONTROL 0x3
#define ERROR_PROTOCOL 0x1

static volatile sig_atomic_t g_stop = 0;

static void on_signal(int signo) {
  (void)signo;
  g_stop = 1;
}

typedef struct {
  SSL_CTX *ctx;
  int mode_h2;
  const char *alpn;
  size_t large_bytes;
  size_t chunk_bytes;
  pthread_mutex_t lock;
  unsigned long accepts;
  unsigned long active;
  unsigned long max_active;
  unsigned long long h2_streams;
  unsigned long long h1_requests;
  unsigned long long bytes;
} Shared;

typedef struct {
  int fd;
  Shared *shared;
  unsigned long conn_id;
} ConnArg;

/* ---- Logging and shared counters ---- */

static void peer_log(const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  flockfile(stderr);
  vfprintf(stderr, fmt, args);
  funlockfile(stderr);
  va_end(args);
}

static void stats_accept(Shared *s, unsigned long conn_id) {
  pthread_mutex_lock(&s->lock);
  s->accepts++;
  s->active++;
  if (s->active > s->max_active) {
    s->max_active = s->active;
  }
  unsigned long accepts = s->accepts;
  pthread_mutex_unlock(&s->lock);
  peer_log("peer accept %lu\n", accepts);
  (void)conn_id;
}

static void stats_conn_done(Shared *s, unsigned long conn_id) {
  pthread_mutex_lock(&s->lock);
  if (s->active > 0) {
    s->active--;
  }
  pthread_mutex_unlock(&s->lock);
  peer_log("peer connection %lu closed\n", conn_id);
}

static void stats_add(Shared *s, unsigned long long streams, unsigned long long h1_requests,
                      unsigned long long bytes) {
  pthread_mutex_lock(&s->lock);
  s->h2_streams += streams;
  s->h1_requests += h1_requests;
  s->bytes += bytes;
  pthread_mutex_unlock(&s->lock);
}

/* ---- TLS helpers ---- */

static void log_ssl_error(const char *where) {
  unsigned long err = ERR_get_error();
  if (err != 0) {
    char buf[256];
    ERR_error_string_n(err, buf, sizeof buf);
    peer_log("peer %s ssl error: %s\n", where, buf);
  } else {
    peer_log("peer %s ssl error\n", where);
  }
}

static int ssl_write_all(SSL *ssl, const void *buf, size_t len) {
  const char *p = (const char *)buf;
  while (len > 0) {
    int chunk = len > 16384 ? 16384 : (int)len;
    int n = SSL_write(ssl, p, chunk);
    if (n <= 0) {
      return -1;
    }
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

static int ssl_read_exact(SSL *ssl, void *buf, size_t len) {
  char *p = (char *)buf;
  while (len > 0) {
    int n = SSL_read(ssl, p, len > 16384 ? 16384 : (int)len);
    if (n <= 0) {
      return -1;
    }
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  (void)ssl;
  const char *want = (const char *)arg;
  size_t want_len = strlen(want);
  unsigned int i = 0;
  while (i < inlen) {
    unsigned int len = in[i];
    if (i + 1 + len > inlen) {
      break;
    }
    if (len == want_len && memcmp(in + i + 1, want, want_len) == 0) {
      *out = in + i + 1;
      *outlen = (unsigned char)len;
      return SSL_TLSEXT_ERR_OK;
    }
    i += 1 + len;
  }
  return SSL_TLSEXT_ERR_ALERT_FATAL;
}

static int send_frame(SSL *ssl, uint8_t type, uint8_t flags, uint32_t stream_id,
                      const unsigned char *payload, uint32_t len) {
  unsigned char header[9];
  header[0] = (unsigned char)((len >> 16) & 0xff);
  header[1] = (unsigned char)((len >> 8) & 0xff);
  header[2] = (unsigned char)(len & 0xff);
  header[3] = type;
  header[4] = flags;
  header[5] = (unsigned char)((stream_id >> 24) & 0x7f);
  header[6] = (unsigned char)((stream_id >> 16) & 0xff);
  header[7] = (unsigned char)((stream_id >> 8) & 0xff);
  header[8] = (unsigned char)(stream_id & 0xff);
  if (len == 0) {
    return ssl_write_all(ssl, header, sizeof header);
  }
  if (len <= 16384) {
    unsigned char stack_buf[9 + 16384];
    memcpy(stack_buf, header, sizeof header);
    memcpy(stack_buf + sizeof header, payload, len);
    return ssl_write_all(ssl, stack_buf, 9 + (size_t)len);
  }
  if (ssl_write_all(ssl, header, sizeof header) != 0) {
    return -1;
  }
  return ssl_write_all(ssl, payload, len);
}

static int send_goaway(SSL *ssl, uint32_t error_code) {
  unsigned char payload[8];
  memset(payload, 0, sizeof payload);
  payload[4] = (unsigned char)((error_code >> 24) & 0xff);
  payload[5] = (unsigned char)((error_code >> 16) & 0xff);
  payload[6] = (unsigned char)((error_code >> 8) & 0xff);
  payload[7] = (unsigned char)(error_code & 0xff);
  return send_frame(ssl, FRAME_GOAWAY, 0, 0, payload, 8);
}

/* ---- Response sizing and deterministic body pattern ---- */

static size_t body_byte_at(size_t offset) { return offset % 251u; }

/* Returns 1 for a known path and fills size_out with the response body length. */
static int response_size_for_path(const char *path, size_t large_bytes, size_t *size_out) {
  size_t len = strlen(path);
  const char *query = strchr(path, '?');
  if (query != NULL) {
    len = (size_t)(query - path);
  }
  if (len == 10 && strncmp(path, "/blob/page", 10) == 0) {
    *size_out = 4096;
    return 1;
  }
  if (len == 11 && strncmp(path, "/blob/large", 11) == 0) {
    *size_out = large_bytes;
    return 1;
  }
  if (len == 19 && strncmp(path, "/cosmos/manifest100", 19) == 0) {
    *size_out = 81920;
    return 1;
  }
  if (len == 19 && strncmp(path, "/cosmos/manifest500", 19) == 0) {
    *size_out = 184320;
    return 1;
  }
  if (len == 13 && strncmp(path, "/cosmos/slice", 13) == 0) {
    *size_out = 1048576;
    return 1;
  }
  if (len == 13 && strncmp(path, "/cosmos/title", 13) == 0) {
    *size_out = 204800;
    return 1;
  }
  if (len == 13 && strncmp(path, "/cosmos/point", 13) == 0) {
    *size_out = 3072;
    return 1;
  }
  if (len == 12 && strncmp(path, "/cosmos/body", 12) == 0) {
    *size_out = 400;
    return 1;
  }
  return 0;
}

/* ---- Minimal HPACK path decoder (literal without indexing / indexed static, no Huffman) ---- */

static int read_integer(const unsigned char *block, size_t length, size_t *position,
                        unsigned prefix_bits, size_t *value_out) {
  if (*position >= length) {
    return -1;
  }
  unsigned mask = (1u << prefix_bits) - 1u;
  size_t value = block[*position] & mask;
  (*position)++;
  if (value < mask) {
    *value_out = value;
    return 0;
  }
  unsigned shift = 0;
  for (;;) {
    if (*position >= length) {
      return -1;
    }
    unsigned char octet = block[(*position)++];
    value += (size_t)(octet & 0x7fu) << shift;
    if ((octet & 0x80u) == 0) {
      break;
    }
    shift += 7;
    if (shift > 28) {
      return -1;
    }
  }
  *value_out = value;
  return 0;
}

static int read_string(const unsigned char *block, size_t length, size_t *position,
                       const unsigned char **value_out, size_t *value_length_out) {
  if (*position >= length) {
    return -1;
  }
  int huffman = (block[*position] & 0x80u) != 0;
  size_t string_length = 0;
  if (read_integer(block, length, position, 7, &string_length) != 0) {
    return -1;
  }
  if (string_length > length - *position) {
    return -1;
  }
  *value_out = block + *position;
  *value_length_out = string_length;
  *position += string_length;
  return huffman ? -1 : 0;
}

static int copy_literal(char *out, size_t capacity, const unsigned char *bytes, size_t length) {
  if (length + 1 > capacity) {
    return -1;
  }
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
      if (read_integer(block, length, &position, 7, &index) != 0) {
        return -1;
      }
      if (index == 4 && !found) {
        if (copy_literal(path_out, capacity, (const unsigned char *)"/", 1) != 0) {
          return -1;
        }
        found = 1;
      } else if (index == 5 && !found) {
        const char *indexed = "/index.html";
        if (copy_literal(path_out, capacity, (const unsigned char *)indexed,
                         strlen(indexed)) != 0) {
          return -1;
        }
        found = 1;
      }
    } else if ((first & 0x40u) != 0) {
      size_t name_index = 0;
      int is_path;
      if (read_integer(block, length, &position, 6, &name_index) != 0) {
        return -1;
      }
      if (name_index == 0) {
        const unsigned char *name_bytes = NULL;
        size_t name_length = 0;
        if (read_string(block, length, &position, &name_bytes, &name_length) != 0) {
          return -1;
        }
        is_path = name_length == 5 && memcmp(name_bytes, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value_bytes = NULL;
      size_t value_length = 0;
      if (read_string(block, length, &position, &value_bytes, &value_length) != 0) {
        return -1;
      }
      if (is_path && !found && copy_literal(path_out, capacity, value_bytes, value_length) == 0) {
        found = 1;
      }
    } else if ((first & 0x20u) != 0) {
      size_t table_size = 0;
      if (read_integer(block, length, &position, 5, &table_size) != 0) {
        return -1;
      }
      (void)table_size;
    } else {
      size_t name_index = 0;
      int is_path;
      if (read_integer(block, length, &position, 4, &name_index) != 0) {
        return -1;
      }
      if (name_index == 0) {
        const unsigned char *name_bytes = NULL;
        size_t name_length = 0;
        if (read_string(block, length, &position, &name_bytes, &name_length) != 0) {
          return -1;
        }
        is_path = name_length == 5 && memcmp(name_bytes, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value_bytes = NULL;
      size_t value_length = 0;
      if (read_string(block, length, &position, &value_bytes, &value_length) != 0) {
        return -1;
      }
      if (is_path && !found && copy_literal(path_out, capacity, value_bytes, value_length) == 0) {
        found = 1;
      }
    }
  }
  return found ? 0 : -1;
}

/* ---- HTTP/2 connection state ---- */

typedef struct {
  uint32_t id;
  size_t body_len;
  size_t offset;
  int64_t send_window;
  int headers_sent;
  int end_sent;
  int cancelled;
} H2Stream;

typedef struct {
  SSL *ssl;
  Shared *shared;
  int64_t conn_window;
  int64_t peer_stream_window;
  H2Stream *streams;
  size_t stream_count;
  size_t stream_cap;
  size_t rr;
  size_t chunk_bytes;
  int failed;
  /* pending header block (CONTINUATION support) */
  int header_pending;
  uint32_t header_stream_id;
  unsigned char *header_block;
  size_t header_len;
  size_t header_cap;
} H2Conn;

static int h2_send_response_headers(H2Conn *c, uint32_t stream_id, size_t body_len,
                                    int known) {
  unsigned char block[128];
  size_t used = 0;
  block[used++] = known ? 0x88 : 0x8d; /* indexed static :status 200 / 404 */
  char value[32];
  int vlen = snprintf(value, sizeof value, "%zu", known ? body_len : (size_t)0);
  if (vlen < 0 || (size_t)vlen >= sizeof value) {
    return -1;
  }
  /* literal without indexing, indexed static name 28 (:content-length): 0000 1111 + 13 */
  block[used++] = 0x0f;
  block[used++] = 0x0d;
  if ((size_t)vlen >= 127 || used + 1 + (size_t)vlen > sizeof block) {
    return -1;
  }
  block[used++] = (unsigned char)vlen;
  memcpy(block + used, value, (size_t)vlen);
  used += (size_t)vlen;
  uint8_t flags = FLAG_END_HEADERS;
  if (!known || body_len == 0) {
    flags |= FLAG_END_STREAM;
  }
  return send_frame(c->ssl, FRAME_HEADERS, flags, stream_id, block, (uint32_t)used);
}

static H2Stream *find_stream(H2Conn *c, uint32_t id) {
  for (size_t i = 0; i < c->stream_count; i++) {
    if (c->streams[i].id == id) {
      return &c->streams[i];
    }
  }
  return NULL;
}

static H2Stream *append_stream(H2Conn *c, uint32_t id, size_t body_len) {
  if (c->stream_count == c->stream_cap) {
    size_t next_cap = c->stream_cap == 0 ? 16 : c->stream_cap * 2;
    H2Stream *next = (H2Stream *)realloc(c->streams, next_cap * sizeof(H2Stream));
    if (next == NULL) {
      return NULL;
    }
    c->streams = next;
    c->stream_cap = next_cap;
  }
  H2Stream *s = &c->streams[c->stream_count++];
  memset(s, 0, sizeof *s);
  s->id = id;
  s->body_len = body_len;
  s->send_window = c->peer_stream_window;
  s->headers_sent = 1;
  s->end_sent = body_len == 0;
  return s;
}

/* Sends as much response DATA as current connection and stream windows allow, round-robin
 * across live streams. Returns 0 on success, -1 on write failure. */
static int schedule_streams(H2Conn *c) {
  int progress = 1;
  while (progress && c->conn_window > 0 && c->stream_count > 0) {
    progress = 0;
    size_t count = c->stream_count;
    size_t start = c->rr % count;
    for (size_t k = 0; k < count; k++) {
      if (c->conn_window <= 0) {
        break;
      }
      size_t idx = (start + k) % count;
      H2Stream *s = &c->streams[idx];
      if (s->cancelled || s->end_sent || !s->headers_sent) {
        continue;
      }
      if (s->offset >= s->body_len || s->send_window <= 0) {
        continue;
      }
      size_t remaining = s->body_len - s->offset;
      size_t maxb = c->chunk_bytes;
      if (maxb > remaining) {
        maxb = remaining;
      }
      if ((int64_t)maxb > s->send_window) {
        maxb = (size_t)s->send_window;
      }
      if ((int64_t)maxb > c->conn_window) {
        maxb = (size_t)c->conn_window;
      }
      if (maxb > 16384) {
        maxb = 16384;
      }
      if (maxb == 0) {
        continue;
      }
      unsigned char buf[16384];
      for (size_t i = 0; i < maxb; i++) {
        buf[i] = (unsigned char)body_byte_at(s->offset + i);
      }
      int end = (s->offset + maxb >= s->body_len);
      if (send_frame(c->ssl, FRAME_DATA, end ? FLAG_END_STREAM : 0, s->id, buf,
                     (uint32_t)maxb) != 0) {
        c->failed = 1;
        return -1;
      }
      s->offset += maxb;
      s->send_window -= (int64_t)maxb;
      c->conn_window -= (int64_t)maxb;
      stats_add(c->shared, 0, 0, (unsigned long long)maxb);
      if (end) {
        s->end_sent = 1;
      }
      c->rr = (idx + 1) % count;
      progress = 1;
    }
  }
  return 0;
}

static void handle_headers_block(H2Conn *c, uint32_t stream_id, int end_stream,
                                 const unsigned char *block, size_t len) {
  (void)end_stream;
  if (stream_id == 0 || (stream_id & 1u) == 0) {
    return;
  }
  char path[512];
  if (decode_path(block, len, path, sizeof path) != 0) {
    peer_log("peer h2: bad request header block on stream %u\n", (unsigned)stream_id);
    send_goaway(c->ssl, ERROR_PROTOCOL);
    c->failed = 1;
    return;
  }
  size_t body_len = 0;
  int known = response_size_for_path(path, c->shared->large_bytes, &body_len);
  if (append_stream(c, stream_id, known ? body_len : 0) == NULL) {
    c->failed = 1;
    return;
  }
  stats_add(c->shared, 1, 0, 0);
  if (h2_send_response_headers(c, stream_id, body_len, known) != 0) {
    c->failed = 1;
    return;
  }
}

static int append_header_chunk(H2Conn *c, const unsigned char *bytes, size_t len, int end_headers) {
  if (c->header_len + len > c->header_cap) {
    size_t next_cap = c->header_cap == 0 ? 1024 : c->header_cap * 2;
    while (next_cap < c->header_len + len) {
      next_cap *= 2;
    }
    unsigned char *next = (unsigned char *)realloc(c->header_block, next_cap);
    if (next == NULL) {
      return -1;
    }
    c->header_block = next;
    c->header_cap = next_cap;
  }
  if (len > 0) {
    memcpy(c->header_block + c->header_len, bytes, len);
    c->header_len += len;
  }
  if (end_headers) {
    uint32_t sid = c->header_stream_id;
    c->header_pending = 0;
    handle_headers_block(c, sid, 0, c->header_block, c->header_len);
    c->header_len = 0;
  }
  return 0;
}

static void serve_h2(SSL *ssl, Shared *shared, unsigned long conn_id) {
  static const unsigned char preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
  H2Conn c;
  memset(&c, 0, sizeof c);
  c.ssl = ssl;
  c.shared = shared;
  c.conn_window = 65535;
  c.peer_stream_window = 65535;
  c.chunk_bytes = shared->chunk_bytes;
  c.header_stream_id = 0;

  /* Server SETTINGS (default empty) right after the handshake. */
  if (send_frame(ssl, FRAME_SETTINGS, 0, 0, NULL, 0) != 0) {
    goto done;
  }
  unsigned char got_preface[24];
  if (ssl_read_exact(ssl, got_preface, sizeof got_preface) != 0) {
    goto done;
  }
  if (memcmp(got_preface, preface, sizeof got_preface) != 0) {
    peer_log("peer h2: bad client preface on connection %lu\n", conn_id);
    goto done;
  }
  while (!c.failed && !g_stop) {
    unsigned char header[9];
    if (ssl_read_exact(ssl, header, sizeof header) != 0) {
      break;
    }
    uint32_t len = ((uint32_t)header[0] << 16) | ((uint32_t)header[1] << 8) | header[2];
    uint8_t type = header[3];
    uint8_t flags = header[4];
    uint32_t stream_id = (((uint32_t)header[5] & 0x7fu) << 24) |
                         ((uint32_t)header[6] << 16) | ((uint32_t)header[7] << 8) | header[8];
    if (len > (1u << 20)) {
      peer_log("peer h2: frame too large on connection %lu\n", conn_id);
      send_goaway(ssl, ERROR_PROTOCOL);
      break;
    }
    unsigned char *payload = NULL;
    if (len > 0) {
      payload = (unsigned char *)malloc(len);
      if (payload == NULL) {
        break;
      }
      if (ssl_read_exact(ssl, payload, len) != 0) {
        free(payload);
        break;
      }
    }
    int rc = 0;
    switch (type) {
      case FRAME_SETTINGS:
        if ((flags & FLAG_ACK) == 0) {
          if (len % 6 != 0) {
            send_goaway(ssl, ERROR_PROTOCOL);
            c.failed = 1;
            break;
          }
          for (uint32_t off = 0; off < len; off += 6) {
            uint16_t id = (uint16_t)(((uint16_t)payload[off] << 8) | payload[off + 1]);
            uint32_t value = ((uint32_t)payload[off + 2] << 24) |
                             ((uint32_t)payload[off + 3] << 16) |
                             ((uint32_t)payload[off + 4] << 8) | payload[off + 5];
            if (id == 4) { /* INITIAL_WINDOW_SIZE */
              if (value > 0x7fffffffu) {
                peer_log("peer h2: INITIAL_WINDOW_SIZE out of range on connection %lu\n", conn_id);
                send_goaway(ssl, ERROR_FLOW_CONTROL);
                c.failed = 1;
                break;
              }
              int64_t delta = (int64_t)value - c.peer_stream_window;
              c.peer_stream_window = (int64_t)value;
              for (size_t i = 0; i < c.stream_count; i++) {
                c.streams[i].send_window += delta;
              }
            }
          }
          if (!c.failed) {
            rc = send_frame(ssl, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0);
          }
        }
        break;
      case FRAME_WINDOW_UPDATE: {
        if (len != 4) {
          send_goaway(ssl, ERROR_PROTOCOL);
          c.failed = 1;
          break;
        }
        uint32_t increment = (((uint32_t)payload[0] & 0x7fu) << 24) |
                             ((uint32_t)payload[1] << 16) |
                             ((uint32_t)payload[2] << 8) | payload[3];
        if (increment == 0) {
          peer_log("peer h2: zero WINDOW_UPDATE increment on connection %lu\n", conn_id);
          if (stream_id == 0) {
            send_goaway(ssl, ERROR_PROTOCOL);
            c.failed = 1;
          } else {
            unsigned char rst[4] = {0, 0, 0, ERROR_PROTOCOL};
            rc = send_frame(ssl, FRAME_RST_STREAM, 0, stream_id, rst, 4);
          }
          break;
        }
        if (stream_id == 0) {
          if (c.conn_window + (int64_t)increment > 0x7fffffffLL) {
            send_goaway(ssl, ERROR_FLOW_CONTROL);
            c.failed = 1;
            break;
          }
          c.conn_window += (int64_t)increment;
        } else {
          H2Stream *s = find_stream(&c, stream_id);
          if (s != NULL) {
            if (s->send_window + (int64_t)increment > 0x7fffffffLL) {
              unsigned char rst[4] = {0, 0, 0, ERROR_FLOW_CONTROL};
              s->cancelled = 1;
              rc = send_frame(ssl, FRAME_RST_STREAM, 0, stream_id, rst, 4);
            } else {
              s->send_window += (int64_t)increment;
            }
          }
        }
        break;
      }
      case FRAME_PING:
        if ((flags & FLAG_ACK) == 0 && len == 8) {
          rc = send_frame(ssl, FRAME_PING, FLAG_ACK, 0, payload, 8);
        }
        break;
      case FRAME_HEADERS:
        if (stream_id == 0) {
          rc = send_goaway(ssl, ERROR_PROTOCOL);
          c.failed = 1;
          break;
        }
        if (c.header_pending) {
          send_goaway(ssl, ERROR_PROTOCOL);
          c.failed = 1;
          break;
        }
        c.header_stream_id = stream_id;
        c.header_len = 0;
        if ((flags & FLAG_END_HEADERS) != 0) {
          handle_headers_block(&c, stream_id, (flags & FLAG_END_STREAM) != 0, payload, len);
        } else {
          c.header_pending = 1;
          if (append_header_chunk(&c, payload, len, 0) != 0) {
            c.failed = 1;
          }
        }
        break;
      case FRAME_CONTINUATION:
        if (!c.header_pending || stream_id != c.header_stream_id) {
          send_goaway(ssl, ERROR_PROTOCOL);
          c.failed = 1;
          break;
        }
        if (append_header_chunk(&c, payload, len, (flags & FLAG_END_HEADERS) != 0) != 0) {
          c.failed = 1;
        }
        break;
      case FRAME_RST_STREAM: {
        H2Stream *s = find_stream(&c, stream_id);
        if (s != NULL) {
          s->cancelled = 1;
        }
        break;
      }
      case FRAME_GOAWAY:
        free(payload);
        payload = NULL;
        goto done;
      default:
        break;
    }
    free(payload);
    if (rc != 0) {
      c.failed = 1;
      break;
    }
    if (!c.failed && schedule_streams(&c) != 0) {
      break;
    }
  }
done:
  free(c.streams);
  free(c.header_block);
}

/* ---- HTTP/1.1 keep-alive server ---- */

static ssize_t find_header_end(const char *buf, size_t used) {
  for (size_t i = 0; i + 3 < used; i++) {
    if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' && buf[i + 3] == '\n') {
      return (ssize_t)(i + 4);
    }
  }
  return -1;
}

static int parse_h1_path(const char *head, size_t head_len, char *path_out, size_t capacity) {
  size_t i = 0;
  while (i < head_len && head[i] != ' ' && head[i] != '\r' && head[i] != '\n') {
    i++;
  }
  while (i < head_len && head[i] == ' ') {
    i++;
  }
  size_t start = i;
  while (i < head_len && head[i] != ' ' && head[i] != '\r' && head[i] != '\n') {
    i++;
  }
  size_t len = i - start;
  if (len == 0 || len + 1 > capacity) {
    return -1;
  }
  memcpy(path_out, head + start, len);
  path_out[len] = '\0';
  return 0;
}

static int stream_pattern_body(SSL *ssl, size_t body_len, Shared *shared) {
  unsigned char buf[16384];
  size_t offset = 0;
  while (offset < body_len) {
    size_t chunk = body_len - offset;
    if (chunk > sizeof buf) {
      chunk = sizeof buf;
    }
    for (size_t i = 0; i < chunk; i++) {
      buf[i] = (unsigned char)body_byte_at(offset + i);
    }
    if (ssl_write_all(ssl, buf, chunk) != 0) {
      return -1;
    }
    offset += chunk;
  }
  if (body_len > 0) {
    stats_add(shared, 0, 0, (unsigned long long)body_len);
  }
  return 0;
}

static void serve_h1(SSL *ssl, Shared *shared) {
  char buf[16384];
  size_t used = 0;
  for (;;) {
    ssize_t header_end = find_header_end(buf, used);
    if (header_end < 0) {
      if (used == sizeof buf) {
        peer_log("peer h1: request head too large\n");
        return;
      }
      int n = SSL_read(ssl, buf + used, (int)(sizeof buf - used));
      if (n <= 0) {
        return;
      }
      used += (size_t)n;
      continue;
    }
    size_t head_len = (size_t)header_end;
    size_t rest = used - head_len;
    char head[8192];
    size_t copy_len = head_len < sizeof head - 1 ? head_len : sizeof head - 1;
    memcpy(head, buf, copy_len);
    head[copy_len] = '\0';
    if (rest > 0) {
      memmove(buf, buf + head_len, rest);
    }
    used = rest;
    char path[512];
    if (parse_h1_path(head, copy_len, path, sizeof path) != 0) {
      peer_log("peer h1: malformed request line\n");
      return;
    }
    size_t body_len = 0;
    int known = response_size_for_path(path, shared->large_bytes, &body_len);
    char response[512];
    int rlen = snprintf(response, sizeof response,
                        "HTTP/1.1 %s\r\ncontent-length: %zu\r\n"
                        "content-type: application/octet-stream\r\n"
                        "connection: keep-alive\r\n\r\n",
                        known ? "200 OK" : "404 Not Found", known ? body_len : (size_t)0);
    if (rlen < 0 || (size_t)rlen >= sizeof response) {
      return;
    }
    stats_add(shared, 0, 1, 0);
    if (ssl_write_all(ssl, response, (size_t)rlen) != 0) {
      return;
    }
    if (known && body_len > 0) {
      if (stream_pattern_body(ssl, body_len, shared) != 0) {
        return;
      }
    }
  }
}

static void *serve_connection(void *arg) {
  ConnArg *ctx = (ConnArg *)arg;
  int fd = ctx->fd;
  Shared *shared = ctx->shared;
  unsigned long conn_id = ctx->conn_id;
  free(ctx);

  SSL *ssl = SSL_new(shared->ctx);
  if (ssl == NULL) {
    close(fd);
    stats_conn_done(shared, conn_id);
    return NULL;
  }
  int nodelay = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof nodelay);
  SSL_set_fd(ssl, fd);
  if (SSL_accept(ssl) <= 0) {
    log_ssl_error("accept");
    SSL_free(ssl);
    close(fd);
    stats_conn_done(shared, conn_id);
    return NULL;
  }
  if (shared->mode_h2) {
    serve_h2(ssl, shared, conn_id);
  } else {
    serve_h1(ssl, shared);
  }
  SSL_shutdown(ssl);
  SSL_free(ssl);
  close(fd);
  stats_conn_done(shared, conn_id);
  return NULL;
}

static void usage(void) {
  fprintf(stderr,
          "usage: http2-mixed-peer --alpn <h2|http/1.1> --cert <path> --key <path> "
          "[--large-bytes <n>] [--chunk-bytes <n>]\n");
}

int main(int argc, char **argv) {
  const char *alpn = NULL;
  const char *cert = NULL;
  const char *key = NULL;
  size_t large_bytes = 16777216u;
  size_t chunk_bytes = 16384u;
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
      usage();
      return 0;
    } else if (strcmp(argv[i], "--alpn") == 0 && i + 1 < argc) {
      alpn = argv[++i];
    } else if (strcmp(argv[i], "--cert") == 0 && i + 1 < argc) {
      cert = argv[++i];
    } else if (strcmp(argv[i], "--key") == 0 && i + 1 < argc) {
      key = argv[++i];
    } else if (strcmp(argv[i], "--large-bytes") == 0 && i + 1 < argc) {
      char *end = NULL;
      unsigned long long v = strtoull(argv[++i], &end, 10);
      if (end == argv[i] || *end != '\0' || v == 0 || v > (1ULL << 32)) {
        fprintf(stderr, "http2-mixed-peer: invalid --large-bytes\n");
        return 2;
      }
      large_bytes = (size_t)v;
    } else if (strcmp(argv[i], "--chunk-bytes") == 0 && i + 1 < argc) {
      char *end = NULL;
      unsigned long long v = strtoull(argv[++i], &end, 10);
      if (end == argv[i] || *end != '\0' || v == 0 || v > 16384) {
        fprintf(stderr, "http2-mixed-peer: invalid --chunk-bytes\n");
        return 2;
      }
      chunk_bytes = (size_t)v;
    } else {
      fprintf(stderr, "http2-mixed-peer: unexpected argument or missing value\n");
      usage();
      return 2;
    }
  }
  int mode_h2;
  if (alpn == NULL || cert == NULL || key == NULL) {
    usage();
    return 2;
  }
  if (strcmp(alpn, "h2") == 0) {
    mode_h2 = 1;
  } else if (strcmp(alpn, "http/1.1") == 0) {
    mode_h2 = 0;
  } else {
    fprintf(stderr, "http2-mixed-peer: invalid --alpn\n");
    usage();
    return 2;
  }

  signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  memset(&sa, 0, sizeof sa);
  sa.sa_handler = on_signal;
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, NULL);
  sigaction(SIGTERM, &sa, NULL);

  SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
  if (ctx == NULL) {
    log_ssl_error("ctx");
    return 1;
  }
  SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
  if (SSL_CTX_use_certificate_chain_file(ctx, cert) != 1 ||
      SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1) {
    log_ssl_error("certificate");
    SSL_CTX_free(ctx);
    return 1;
  }
  if (SSL_CTX_check_private_key(ctx) != 1) {
    log_ssl_error("private key");
    SSL_CTX_free(ctx);
    return 1;
  }
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select_cb, (void *)alpn);

  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) {
    perror("socket");
    SSL_CTX_free(ctx);
    return 1;
  }
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
    peer_log("peer: invalid loopback address\n");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) != 0) {
    perror("bind");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  if (listen(lfd, 128) != 0) {
    perror("listen");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  socklen_t addr_len = sizeof addr;
  if (getsockname(lfd, (struct sockaddr *)&addr, &addr_len) != 0) {
    perror("getsockname");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  Shared shared;
  memset(&shared, 0, sizeof shared);
  shared.ctx = ctx;
  shared.mode_h2 = mode_h2;
  shared.alpn = alpn;
  shared.large_bytes = large_bytes;
  shared.chunk_bytes = chunk_bytes;
  pthread_mutex_init(&shared.lock, NULL);

  printf("PORT %u\n", (unsigned)ntohs(addr.sin_port));
  fflush(stdout);
  printf("LISTENING\n");
  fflush(stdout);

  while (!g_stop) {
    fd_set rfds;
    FD_ZERO(&rfds);
    FD_SET(lfd, &rfds);
    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 200000;
    int ready = select(lfd + 1, &rfds, NULL, NULL, &tv);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    if (ready == 0) {
      continue;
    }
    int cfd = accept(lfd, NULL, NULL);
    if (cfd < 0) {
      if (errno == EINTR || errno == ECONNABORTED) {
        continue;
      }
      break;
    }
    ConnArg *arg = (ConnArg *)malloc(sizeof *arg);
    if (arg == NULL) {
      close(cfd);
      continue;
    }
    arg->fd = cfd;
    arg->shared = &shared;
    arg->conn_id = shared.accepts + 1;
    stats_accept(&shared, arg->conn_id);
    pthread_t tid;
    if (pthread_create(&tid, NULL, serve_connection, arg) != 0) {
      close(cfd);
      free(arg);
      pthread_mutex_lock(&shared.lock);
      if (shared.active > 0) {
        shared.active--;
      }
      pthread_mutex_unlock(&shared.lock);
      continue;
    }
    pthread_detach(tid);
  }
  close(lfd);
  /* Give just-closed connections a brief bounded chance to finish before reporting. */
  for (int i = 0; i < 100; i++) {
    pthread_mutex_lock(&shared.lock);
    unsigned long active = shared.active;
    pthread_mutex_unlock(&shared.lock);
    if (active == 0) {
      break;
    }
    struct timespec ts;
    ts.tv_sec = 0;
    ts.tv_nsec = 10000000L;
    nanosleep(&ts, NULL);
  }
  pthread_mutex_lock(&shared.lock);
  unsigned long accepts = shared.accepts;
  unsigned long max_active = shared.max_active;
  unsigned long long h2_streams = shared.h2_streams;
  unsigned long long h1_requests = shared.h1_requests;
  unsigned long long bytes = shared.bytes;
  pthread_mutex_unlock(&shared.lock);
  fprintf(stderr,
          "peer summary accepts=%lu max_active=%lu h2_streams=%llu h1_requests=%llu bytes=%llu\n",
          accepts, max_active, h2_streams, h1_requests, bytes);
  fflush(stderr);
  SSL_CTX_free(ctx);
  pthread_mutex_destroy(&shared.lock);
  return 0;
}
