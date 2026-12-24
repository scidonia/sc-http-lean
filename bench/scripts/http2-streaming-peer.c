/*
 * Loopback HTTP/2 streaming peer for the non-retaining HTTP/2 client benchmark.
 *
 * Usage: http2-streaming-peer --workload sse|large|paused --streams N --frames F
 *          --frame-bytes B --interval-ms I --body-bytes N --chunk-bytes C
 *          [--tls --cert PEM --key PEM]
 *
 * Binds 127.0.0.1 on an ephemeral port (cleartext h2c), prints `PORT <n>` and
 * `LISTENING` on stdout, and serves scripted HTTP/2 responses on one connection per
 * accepted client: `/sse/<index>` sends `--frames` non-empty SSE-style DATA frames of
 * `--frame-bytes` octets each with deterministic token/comment text padded to the exact
 * frame size (optionally paced by `--interval-ms`), then trailing `usage` and `done`
 * fields; `/large/<index>` sends `--body-bytes` in `--chunk-bytes` DATA frames with a
 * deterministic repeated chunk pattern and trailing `x-checksum`/`x-tail`; `/paused-a`
 * and `/paused-b` use the same large-body script. The sender is credit-respecting:
 * it tracks the connection and per-stream send windows from the client's initial
 * 65535 octets and SETTINGS/WINDOW_UPDATE frames, never writes DATA beyond available
 * credit, and stops a stream on client RST_STREAM without disturbing siblings. Each
 * stream script runs on a detached thread so concurrent streams multiplex fairly.
 * Accepts are logged on stderr, ending with `peer accepts <n>` on shutdown. No public
 * network is used. TLS is not implemented by this peer; `--tls` is refused.
 */
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

enum {
  FRAME_DATA = 0x0,
  FRAME_HEADERS = 0x1,
  FRAME_RST_STREAM = 0x3,
  FRAME_SETTINGS = 0x4,
  FRAME_PING = 0x6,
  FRAME_GOAWAY = 0x7,
  FRAME_WINDOW_UPDATE = 0x8,
  FRAME_CONTINUATION = 0x9,
  FLAG_END_STREAM = 0x1,
  FLAG_ACK = 0x1,
  FLAG_END_HEADERS = 0x4,
  FLAG_PADDED = 0x8,
  FLAG_PRIORITY = 0x20,
  MAX_STREAMS = 256
};

static volatile sig_atomic_t g_stop = 0;

static void on_signal(int signo) {
  (void)signo;
  g_stop = 1;
}

typedef struct {
  const char *name;
  const char *value;
} Field;

enum {
  KIND_SSE = 0,
  KIND_LARGE = 1,
  KIND_PAUSED_A = 2,
  KIND_PAUSED_B = 3
};

struct Conn;

typedef struct Stream {
  uint32_t id;
  int64_t send_window;
  int cancelled;
  int ended;
  int in_use;
} Stream;

typedef struct Conn {
  int fd;
  pthread_mutex_t mu;
  pthread_cond_t cv;
  pthread_mutex_t write_mu;
  int64_t conn_window;
  int64_t initial_stream_window;
  int closed;
  Stream streams[MAX_STREAMS];
  size_t stream_count;
  int workload;
  size_t config_streams;
  size_t frames;
  size_t frame_bytes;
  size_t body_bytes;
  size_t chunk_bytes;
  int64_t interval_ms;
  uint64_t chunk_sum;
  unsigned char *chunk_buf;
} Conn;

struct ScriptArg {
  Conn *conn;
  uint32_t stream_id;
  int kind;
  size_t stream_index;
};

static int send_all_fd(int fd, const void *buf, size_t len) {
  const char *p = (const char *)buf;
  while (len > 0) {
    ssize_t n = send(fd, p, len, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (n == 0) {
      return -1;
    }
    p += (size_t)n;
    len -= (size_t)n;
  }
  return 0;
}

static int read_exact_fd(int fd, void *buf, size_t len) {
  char *p = (char *)buf;
  while (len > 0) {
    ssize_t n = recv(fd, p, len, 0);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (n == 0) {
      return -1;
    }
    p += (size_t)n;
    len -= (size_t)n;
  }
  return 0;
}

static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

static size_t frame_length(const unsigned char header[9]) {
  return ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
}

static int send_frame_payload(Conn *conn, uint8_t type, uint8_t flags, uint32_t stream_id,
                              const unsigned char *payload, size_t length) {
  if (length > 0xffffffu) {
    return -1;
  }
  unsigned char header[9];
  header[0] = (unsigned char)((length >> 16) & 0xffu);
  header[1] = (unsigned char)((length >> 8) & 0xffu);
  header[2] = (unsigned char)(length & 0xffu);
  header[3] = type;
  header[4] = flags;
  header[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  header[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  header[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  header[8] = (unsigned char)(stream_id & 0xffu);
  pthread_mutex_lock(&conn->write_mu);
  int rc = send_all_fd(conn->fd, header, sizeof header);
  if (rc == 0 && length > 0) {
    rc = send_all_fd(conn->fd, payload, length);
  }
  pthread_mutex_unlock(&conn->write_mu);
  if (rc != 0) {
    pthread_mutex_lock(&conn->mu);
    conn->closed = 1;
    pthread_cond_broadcast(&conn->cv);
    pthread_mutex_unlock(&conn->mu);
  }
  return rc;
}

static int send_server_settings(Conn *conn) {
  return send_frame_payload(conn, FRAME_SETTINGS, 0, 0, NULL, 0);
}

/* ---- Minimal HPACK response header/trailer encoding (literal without indexing) ---- */

static int validate_field(const char *name, const char *value) {
  if (name == NULL || name[0] == '\0') {
    return -1;
  }
  for (const char *p = name; *p != '\0'; p++) {
    char c = *p;
    if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
          c == '.')) {
      return -1;
    }
  }
  for (const char *p = value; *p != '\0'; p++) {
    unsigned char c = (unsigned char)*p;
    if (c < 0x20 || c >= 0x7f) {
      return -1;
    }
  }
  return 0;
}

static int append_hpack_string(unsigned char *out, size_t *used, size_t capacity,
                               const char *text) {
  size_t length = strlen(text);
  if (length >= 127) {
    return -1;
  }
  if (*used + 1 + length > capacity) {
    return -1;
  }
  out[(*used)++] = (unsigned char)length;
  memcpy(out + *used, text, length);
  *used += length;
  return 0;
}

static int encode_literal_field(unsigned char *out, size_t *used, size_t capacity,
                                const char *name, const char *value) {
  if (validate_field(name, value) != 0) {
    return -1;
  }
  if (*used + 1 > capacity) {
    return -1;
  }
  out[(*used)++] = 0x00;
  if (append_hpack_string(out, used, capacity, name) != 0) {
    return -1;
  }
  if (append_hpack_string(out, used, capacity, value) != 0) {
    return -1;
  }
  return 0;
}

static int send_fields_block(Conn *conn, uint32_t stream_id, const Field *fields, size_t count,
                             int include_status, unsigned extra_flags) {
  unsigned char block[4096];
  size_t used = 0;
  if (include_status) {
    block[used++] = 0x88; /* indexed static :status 200 */
  }
  for (size_t index = 0; index < count; index++) {
    if (encode_literal_field(block, &used, sizeof block, fields[index].name,
                             fields[index].value) != 0) {
      fprintf(stderr, "peer: could not encode field %zu\n", index);
      return -1;
    }
  }
  return send_frame_payload(conn, FRAME_HEADERS, FLAG_END_HEADERS | extra_flags, stream_id,
                            block, used);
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

static Stream *find_stream_locked(Conn *conn, uint32_t stream_id) {
  for (size_t i = 0; i < conn->stream_count; i++) {
    if (conn->streams[i].in_use && conn->streams[i].id == stream_id) {
      return &conn->streams[i];
    }
  }
  return NULL;
}

/* Sends one DATA frame only when both the connection and stream send windows cover the whole
 * payload; otherwise waits for client WINDOW_UPDATE credit. Returns -1 when the stream was
 * reset or the connection closed. */
static int send_data_credit(Conn *conn, uint32_t stream_id, const unsigned char *payload,
                            size_t length, int end_stream) {
  pthread_mutex_lock(&conn->mu);
  Stream *stream = find_stream_locked(conn, stream_id);
  for (;;) {
    if (conn->closed || stream == NULL || stream->cancelled) {
      pthread_mutex_unlock(&conn->mu);
      return -1;
    }
    if (conn->conn_window >= (int64_t)length && stream->send_window >= (int64_t)length) {
      conn->conn_window -= (int64_t)length;
      stream->send_window -= (int64_t)length;
      if (end_stream) {
        stream->ended = 1;
      }
      break;
    }
    pthread_cond_wait(&conn->cv, &conn->mu);
  }
  pthread_mutex_unlock(&conn->mu);
  return send_frame_payload(conn, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0, stream_id,
                            payload, length);
}

/* ---- Deterministic payload generators ---- */

static size_t sse_prefix(unsigned char *out, size_t capacity, size_t stream_index,
                         size_t frame_index) {
  char tmp[192];
  int n;
  if (frame_index % 2 == 0) {
    n = snprintf(tmp, sizeof tmp, "data: {\"token\":\"t%zu\",\"stream\":\"%zu\"}\n\n",
                 frame_index, stream_index);
  } else {
    n = snprintf(tmp, sizeof tmp, ": keep-alive %zu\n", frame_index);
  }
  if (n < 0) {
    return 0;
  }
  size_t length = (size_t)n;
  if (length > capacity) {
    length = capacity;
  }
  memcpy(out, tmp, length);
  return length;
}

static void fill_sse_frame(unsigned char *out, size_t frame_bytes, size_t stream_index,
                           size_t frame_index) {
  size_t prefix = sse_prefix(out, frame_bytes, stream_index, frame_index);
  for (size_t p = prefix; p < frame_bytes; p++) {
    out[p] = (unsigned char)('a' + ((frame_index + p) % 26));
  }
}

static void sleep_millis(uint64_t millis) {
  struct timespec ts;
  ts.tv_sec = (time_t)(millis / 1000u);
  ts.tv_nsec = (long)((millis % 1000u) * 1000000u);
  while (nanosleep(&ts, &ts) != 0 && errno == EINTR) {
    if (g_stop) {
      return;
    }
  }
}

/* ---- Per-stream response scripts ---- */

static void *stream_script(void *raw) {
  struct ScriptArg *arg = (struct ScriptArg *)raw;
  Conn *conn = arg->conn;
  uint32_t sid = arg->stream_id;
  int kind = arg->kind;
  size_t index = arg->stream_index;
  free(arg);

  if (kind == KIND_SSE) {
    char stream_id[64];
    snprintf(stream_id, sizeof stream_id, "sse-%zu", index);
    Field headers[] = {
      {"content-type", "text/event-stream"},
      {"x-stream-id", stream_id}
    };
    size_t total = conn->frames * conn->frame_bytes;
    char usage[64];
    snprintf(usage, sizeof usage, "%zu", total);
    Field trailers[] = {
      {"usage", usage},
      {"done", "DONE"}
    };
    unsigned char *frame = (unsigned char *)malloc(conn->frame_bytes == 0 ? 1 : conn->frame_bytes);
    if (frame == NULL) {
      return NULL;
    }
    int ok = send_headers_fields(conn, sid, headers, 2, 0) == 0;
    for (size_t k = 0; ok && k < conn->frames; k++) {
      fill_sse_frame(frame, conn->frame_bytes, index, k);
      if (send_data_credit(conn, sid, frame, conn->frame_bytes, 0) != 0) {
        ok = 0;
        break;
      }
      if (conn->interval_ms > 0 && k + 1 < conn->frames) {
        sleep_millis((uint64_t)conn->interval_ms);
      }
    }
    if (ok) {
      (void)send_trailers_fields(conn, sid, trailers, 2);
    }
    free(frame);
    return NULL;
  }

  /* /large, /paused-a and /paused-b share the chunked body script. */
  size_t body = conn->body_bytes;
  size_t chunk = conn->chunk_bytes;
  size_t chunks = chunk == 0 ? 0 : body / chunk;
  char range[96];
  snprintf(range, sizeof range, "bytes 0-%zu/%zu", body == 0 ? 0 : body - 1, body);
  char stream_id[64];
  const char *tail;
  if (kind == KIND_PAUSED_A) {
    snprintf(stream_id, sizeof stream_id, "paused-a");
    tail = "paused-a";
  } else if (kind == KIND_PAUSED_B) {
    snprintf(stream_id, sizeof stream_id, "paused-b");
    tail = "paused-b";
  } else {
    snprintf(stream_id, sizeof stream_id, "large-%zu", index);
    tail = "large";
  }
  Field headers[] = {
    {"content-type", "application/octet-stream"},
    {"content-range", range},
    {"x-stream-id", stream_id}
  };
  char checksum[64];
  snprintf(checksum, sizeof checksum, "%" PRIu64, conn->chunk_sum * (uint64_t)chunks);
  Field trailers[] = {
    {"x-checksum", checksum},
    {"x-tail", tail}
  };
  int ok = send_headers_fields(conn, sid, headers, 3, 0) == 0;
  for (size_t c = 0; ok && c < chunks; c++) {
    if (send_data_credit(conn, sid, conn->chunk_buf, chunk, 0) != 0) {
      ok = 0;
      break;
    }
  }
  if (ok) {
    (void)send_trailers_fields(conn, sid, trailers, 2);
  }
  return NULL;
}

/* ---- HPACK request path decoding ---- */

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

/* ---- Frame reading and connection loop ---- */

static int read_frame(Conn *conn, unsigned char header[9], unsigned char **payload_out,
                      size_t *length_out) {
  if (read_exact_fd(conn->fd, header, 9) != 0) {
    return -1;
  }
  size_t length = frame_length(header);
  if (length > (1u << 20)) {
    return -1;
  }
  unsigned char *payload = (unsigned char *)malloc(length == 0 ? 1 : length);
  if (payload == NULL) {
    return -1;
  }
  if (length > 0 && read_exact_fd(conn->fd, payload, length) != 0) {
    free(payload);
    return -1;
  }
  *payload_out = payload;
  *length_out = length;
  return 0;
}

static int read_headers_block(Conn *conn, const unsigned char header[9],
                              unsigned char *payload, size_t length,
                              unsigned char **block_out, size_t *block_len_out) {
  unsigned flags = header[4];
  size_t start = 0;
  size_t end = length;
  if ((flags & FLAG_PADDED) != 0) {
    if (length < 1) {
      free(payload);
      return -1;
    }
    size_t pad = payload[0];
    start += 1;
    if (pad > end - start) {
      free(payload);
      return -1;
    }
    end -= pad;
  }
  if ((flags & FLAG_PRIORITY) != 0) {
    if (end - start < 5) {
      free(payload);
      return -1;
    }
    start += 5;
  }
  if (start > end) {
    free(payload);
    return -1;
  }
  size_t capacity = 256;
  size_t used = end - start;
  unsigned char *block = (unsigned char *)malloc(capacity);
  if (block == NULL) {
    free(payload);
    return -1;
  }
  if (used > capacity) {
    while (used > capacity) {
      capacity *= 2;
    }
    unsigned char *grown = (unsigned char *)realloc(block, capacity);
    if (grown == NULL) {
      free(block);
      free(payload);
      return -1;
    }
    block = grown;
  }
  memcpy(block, payload + start, used);
  free(payload);
  if ((flags & FLAG_END_HEADERS) != 0) {
    *block_out = block;
    *block_len_out = used;
    return 0;
  }
  uint32_t stream_id = frame_stream_id(header);
  for (;;) {
    unsigned char next_header[9];
    unsigned char *next_payload = NULL;
    size_t next_length = 0;
    if (read_frame(conn, next_header, &next_payload, &next_length) != 0) {
      free(block);
      return -1;
    }
    if (next_header[3] != FRAME_CONTINUATION || frame_stream_id(next_header) != stream_id) {
      free(next_payload);
      free(block);
      return -1;
    }
    if (used + next_length > capacity) {
      while (used + next_length > capacity) {
        capacity *= 2;
      }
      unsigned char *grown = (unsigned char *)realloc(block, capacity);
      if (grown == NULL) {
        free(next_payload);
        free(block);
        return -1;
      }
      block = grown;
    }
    memcpy(block + used, next_payload, next_length);
    used += next_length;
    unsigned next_flags = next_header[4];
    free(next_payload);
    if ((next_flags & FLAG_END_HEADERS) != 0) {
      break;
    }
  }
  *block_out = block;
  *block_len_out = used;
  return 0;
}

static size_t parse_index_after_prefix(const char *path, const char *prefix) {
  size_t prefix_len = strlen(prefix);
  if (strncmp(path, prefix, prefix_len) != 0) {
    return 0;
  }
  const char *p = path + prefix_len;
  if (*p == '/') {
    p++;
  } else if (*p != '\0' && *p != '?') {
    return 0;
  }
  char *end = NULL;
  errno = 0;
  unsigned long long value = strtoull(p, &end, 10);
  if (errno != 0 || end == p) {
    return 0;
  }
  return (size_t)value;
}

static int dispatch_request(Conn *conn, uint32_t stream_id, const char *path,
                            unsigned long conn_id) {
  int kind;
  size_t index = 0;
  if (strncmp(path, "/sse", 4) == 0 && (path[4] == '\0' || path[4] == '/' || path[4] == '?')) {
    kind = KIND_SSE;
    index = parse_index_after_prefix(path, "/sse");
    if (index >= conn->config_streams) {
      fprintf(stderr, "peer conn %lu: sse stream index %zu out of range\n", conn_id, index);
      return -1;
    }
  } else if (strncmp(path, "/large", 6) == 0 &&
             (path[6] == '\0' || path[6] == '/' || path[6] == '?')) {
    kind = KIND_LARGE;
    index = parse_index_after_prefix(path, "/large");
    if (index >= conn->config_streams) {
      fprintf(stderr, "peer conn %lu: large stream index %zu out of range\n", conn_id, index);
      return -1;
    }
  } else if (strcmp(path, "/paused-a") == 0) {
    kind = KIND_PAUSED_A;
  } else if (strcmp(path, "/paused-b") == 0) {
    kind = KIND_PAUSED_B;
  } else {
    fprintf(stderr, "peer conn %lu: unknown request path %s\n", conn_id, path);
    return -1;
  }

  pthread_mutex_lock(&conn->mu);
  if (conn->stream_count >= MAX_STREAMS) {
    pthread_mutex_unlock(&conn->mu);
    fprintf(stderr, "peer conn %lu: too many concurrent streams\n", conn_id);
    return -1;
  }
  Stream *stream = &conn->streams[conn->stream_count++];
  stream->id = stream_id;
  stream->send_window = conn->initial_stream_window;
  stream->cancelled = 0;
  stream->ended = 0;
  stream->in_use = 1;
  pthread_mutex_unlock(&conn->mu);

  struct ScriptArg *arg = (struct ScriptArg *)malloc(sizeof *arg);
  if (arg == NULL) {
    return -1;
  }
  arg->conn = conn;
  arg->stream_id = stream_id;
  arg->kind = kind;
  arg->stream_index = index;
  pthread_t tid;
  if (pthread_create(&tid, NULL, stream_script, arg) != 0) {
    free(arg);
    return -1;
  }
  pthread_detach(tid);
  return 0;
}

static int handle_settings(Conn *conn, const unsigned char *payload, size_t length) {
  if (length % 6 != 0) {
    return -1;
  }
  pthread_mutex_lock(&conn->mu);
  for (size_t i = 0; i + 6 <= length; i += 6) {
    uint16_t id = (uint16_t)(((uint16_t)payload[i] << 8) | (uint16_t)payload[i + 1]);
    uint32_t value = ((uint32_t)payload[i + 2] << 24) | ((uint32_t)payload[i + 3] << 16) |
                     ((uint32_t)payload[i + 4] << 8) | (uint32_t)payload[i + 5];
    if (id == 4) {
      int64_t next_window = (int64_t)value;
      int64_t delta = next_window - conn->initial_stream_window;
      conn->initial_stream_window = next_window;
      for (size_t s = 0; s < conn->stream_count; s++) {
        if (conn->streams[s].in_use) {
          conn->streams[s].send_window += delta;
        }
      }
      pthread_cond_broadcast(&conn->cv);
    }
  }
  pthread_mutex_unlock(&conn->mu);
  return send_frame_payload(conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0);
}

static int handle_window_update(Conn *conn, uint32_t stream_id, const unsigned char *payload,
                                size_t length) {
  if (length != 4) {
    return -1;
  }
  uint32_t increment = (((uint32_t)(payload[0] & 0x7fu) << 24) |
                        ((uint32_t)payload[1] << 16) | ((uint32_t)payload[2] << 8) |
                        (uint32_t)payload[3]);
  if (increment == 0) {
    return -1;
  }
  pthread_mutex_lock(&conn->mu);
  if (stream_id == 0) {
    conn->conn_window += (int64_t)increment;
  } else {
    Stream *stream = find_stream_locked(conn, stream_id);
    if (stream != NULL) {
      stream->send_window += (int64_t)increment;
    }
  }
  pthread_cond_broadcast(&conn->cv);
  pthread_mutex_unlock(&conn->mu);
  return 0;
}

static void handle_rst_stream(Conn *conn, uint32_t stream_id) {
  pthread_mutex_lock(&conn->mu);
  Stream *stream = find_stream_locked(conn, stream_id);
  if (stream != NULL) {
    stream->cancelled = 1;
  }
  pthread_cond_broadcast(&conn->cv);
  pthread_mutex_unlock(&conn->mu);
}

static void serve_connection(Conn *conn, unsigned long conn_id) {
  static const unsigned char preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
  int nodelay = 1;
  setsockopt(conn->fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof nodelay);
  if (send_server_settings(conn) != 0) {
    return;
  }
  unsigned char got_preface[24];
  if (read_exact_fd(conn->fd, got_preface, sizeof got_preface) != 0) {
    fprintf(stderr, "peer conn %lu: closed before client preface\n", conn_id);
    return;
  }
  if (memcmp(got_preface, preface, sizeof got_preface) != 0) {
    fprintf(stderr, "peer conn %lu: bad client preface\n", conn_id);
    return;
  }
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0) {
      break;
    }
    uint8_t type = header[3];
    uint8_t flags = header[4];
    uint32_t stream_id = frame_stream_id(header);
    if (type == FRAME_SETTINGS) {
      if ((flags & FLAG_ACK) == 0) {
        if (handle_settings(conn, payload, length) != 0) {
          free(payload);
          break;
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_PING) {
      if ((flags & FLAG_ACK) == 0 && length == 8) {
        if (send_frame_payload(conn, FRAME_PING, FLAG_ACK, 0, payload, 8) != 0) {
          free(payload);
          break;
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      if (handle_window_update(conn, stream_id, payload, length) != 0) {
        free(payload);
        break;
      }
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      handle_rst_stream(conn, stream_id);
      free(payload);
      continue;
    }
    if (type == FRAME_HEADERS) {
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        fprintf(stderr, "peer conn %lu: could not read HEADERS block\n", conn_id);
        break;
      }
      char path[256];
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fprintf(stderr, "peer conn %lu: could not decode :path\n", conn_id);
        free(block);
        break;
      }
      free(block);
      if (dispatch_request(conn, stream_id, path, conn_id) != 0) {
        break;
      }
      continue;
    }
    free(payload);
  }
  pthread_mutex_lock(&conn->mu);
  conn->closed = 1;
  pthread_cond_broadcast(&conn->cv);
  pthread_mutex_unlock(&conn->mu);
  close(conn->fd);
  fprintf(stderr, "peer connection %lu closed\n", conn_id);
}

struct ConnArg {
  Conn *conn;
  unsigned long conn_id;
};

static void *connection_thread(void *raw) {
  struct ConnArg *arg = (struct ConnArg *)raw;
  Conn *conn = arg->conn;
  unsigned long conn_id = arg->conn_id;
  free(arg);
  serve_connection(conn, conn_id);
  return NULL;
}

/* ---- Argument parsing and main ---- */

static int parse_u64(const char *flag, const char *text, unsigned long long *out) {
  if (text == NULL || *text == '\0' || *text == '-') {
    fprintf(stderr, "http2-streaming-peer: %s expects a non-negative integer, got %s\n", flag,
            text == NULL ? "<null>" : text);
    return -1;
  }
  char *end = NULL;
  errno = 0;
  unsigned long long value = strtoull(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0') {
    fprintf(stderr, "http2-streaming-peer: %s expects a non-negative integer, got %s\n", flag,
            text);
    return -1;
  }
  *out = value;
  return 0;
}

static void usage(void) {
  fprintf(stderr,
          "usage: http2-streaming-peer --workload sse|large|paused --streams N --frames F "
          "--frame-bytes B --interval-ms I --body-bytes N --chunk-bytes C "
          "[--tls --cert PEM --key PEM]\n");
}

int main(int argc, char **argv) {
  const char *workload_text = NULL;
  unsigned long long streams_raw = 1;
  unsigned long long frames_raw = 256;
  unsigned long long frame_bytes_raw = 128;
  unsigned long long interval_raw = 1;
  unsigned long long body_raw = 0;
  unsigned long long chunk_raw = 16384;
  int tls_requested = 0;
  int have_streams = 0;
  int have_frames = 0;
  int have_frame_bytes = 0;
  int have_interval = 0;
  int have_body = 0;
  int have_chunk = 0;
  for (int i = 1; i < argc; i++) {
    const char *flag = argv[i];
    if (strcmp(flag, "--help") == 0 || strcmp(flag, "-h") == 0) {
      usage();
      return 0;
    }
    if (strcmp(flag, "--tls") == 0) {
      tls_requested = 1;
      continue;
    }
    if (strcmp(flag, "--cert") == 0 || strcmp(flag, "--key") == 0) {
      if (i + 1 >= argc) {
        fprintf(stderr, "http2-streaming-peer: %s requires a value\n", flag);
        return 2;
      }
      i++;
      continue;
    }
    if (i + 1 >= argc) {
      fprintf(stderr, "http2-streaming-peer: %s requires a value\n", flag);
      return 2;
    }
    const char *value = argv[++i];
    if (strcmp(flag, "--workload") == 0) {
      workload_text = value;
    } else if (strcmp(flag, "--streams") == 0) {
      if (parse_u64(flag, value, &streams_raw) != 0) return 2;
      have_streams = 1;
    } else if (strcmp(flag, "--frames") == 0) {
      if (parse_u64(flag, value, &frames_raw) != 0) return 2;
      have_frames = 1;
    } else if (strcmp(flag, "--frame-bytes") == 0) {
      if (parse_u64(flag, value, &frame_bytes_raw) != 0) return 2;
      have_frame_bytes = 1;
    } else if (strcmp(flag, "--interval-ms") == 0) {
      if (parse_u64(flag, value, &interval_raw) != 0) return 2;
      have_interval = 1;
    } else if (strcmp(flag, "--body-bytes") == 0) {
      if (parse_u64(flag, value, &body_raw) != 0) return 2;
      have_body = 1;
    } else if (strcmp(flag, "--chunk-bytes") == 0) {
      if (parse_u64(flag, value, &chunk_raw) != 0) return 2;
      have_chunk = 1;
    } else {
      fprintf(stderr, "http2-streaming-peer: unknown option %s\n", flag);
      usage();
      return 2;
    }
  }
  (void)have_streams;
  (void)have_frames;
  (void)have_frame_bytes;
  (void)have_interval;
  (void)have_body;
  (void)have_chunk;
  if (tls_requested) {
    fprintf(stderr,
            "http2-streaming-peer: --tls is not implemented by this cleartext h2c peer\n");
    return 2;
  }
  if (workload_text == NULL) {
    fprintf(stderr, "http2-streaming-peer: --workload is required\n");
    usage();
    return 2;
  }
  int workload;
  if (strcmp(workload_text, "sse") == 0) {
    workload = KIND_SSE;
  } else if (strcmp(workload_text, "large") == 0) {
    workload = KIND_LARGE;
  } else if (strcmp(workload_text, "paused") == 0) {
    workload = KIND_PAUSED_A;
  } else {
    fprintf(stderr, "http2-streaming-peer: unknown workload %s\n", workload_text);
    return 2;
  }
  if (streams_raw == 0 || streams_raw > MAX_STREAMS || frames_raw == 0 || frame_bytes_raw == 0 ||
      frame_bytes_raw > (1u << 20) || interval_raw > 3600000ull || chunk_raw == 0 ||
      chunk_raw > 16384ull || chunk_raw > (1u << 20)) {
    fprintf(stderr, "http2-streaming-peer: invalid numeric option range\n");
    return 2;
  }
  if (workload != KIND_SSE) {
    if (body_raw == 0 || body_raw % chunk_raw != 0 || body_raw < chunk_raw) {
      fprintf(stderr,
              "http2-streaming-peer: body_bytes must be a positive multiple of chunk_bytes for "
              "workload %s\n",
              workload_text);
      return 2;
    }
  }
  if (body_raw > (unsigned long long)SIZE_MAX || chunk_raw > (unsigned long long)SIZE_MAX ||
      frame_bytes_raw > (unsigned long long)SIZE_MAX || frames_raw > (unsigned long long)SIZE_MAX) {
    fprintf(stderr, "http2-streaming-peer: size out of range\n");
    return 2;
  }

  uint64_t chunk_sum = 0;
  unsigned char *chunk_buf = (unsigned char *)malloc((size_t)chunk_raw);
  if (chunk_buf == NULL) {
    fprintf(stderr, "http2-streaming-peer: out of memory\n");
    return 1;
  }
  for (size_t p = 0; p < (size_t)chunk_raw; p++) {
    unsigned char b = (unsigned char)((p * 7u + 3u) % 251u);
    chunk_buf[p] = b;
    chunk_sum += (uint64_t)b;
  }

  signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  memset(&sa, 0, sizeof sa);
  sa.sa_handler = on_signal;
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, NULL);
  sigaction(SIGTERM, &sa, NULL);

  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) {
    perror("socket");
    free(chunk_buf);
    return 1;
  }
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
    fprintf(stderr, "http2-streaming-peer: invalid loopback address\n");
    close(lfd);
    free(chunk_buf);
    return 1;
  }
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) != 0) {
    perror("bind");
    close(lfd);
    free(chunk_buf);
    return 1;
  }
  if (listen(lfd, 64) != 0) {
    perror("listen");
    close(lfd);
    free(chunk_buf);
    return 1;
  }
  socklen_t len = sizeof addr;
  if (getsockname(lfd, (struct sockaddr *)&addr, &len) != 0) {
    perror("getsockname");
    close(lfd);
    free(chunk_buf);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(addr.sin_port));
  fflush(stdout);
  printf("LISTENING\n");
  fflush(stdout);

  unsigned long accepts = 0;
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
    accepts++;
    fprintf(stderr, "peer accept %lu\n", accepts);
    Conn *conn = (Conn *)calloc(1, sizeof *conn);
    if (conn == NULL) {
      close(cfd);
      continue;
    }
    conn->fd = cfd;
    pthread_mutex_init(&conn->mu, NULL);
    pthread_cond_init(&conn->cv, NULL);
    pthread_mutex_init(&conn->write_mu, NULL);
    conn->conn_window = 65535;
    conn->initial_stream_window = 65535;
    conn->workload = workload;
    conn->config_streams = (size_t)streams_raw;
    conn->frames = (size_t)frames_raw;
    conn->frame_bytes = (size_t)frame_bytes_raw;
    conn->body_bytes = (size_t)body_raw;
    conn->chunk_bytes = (size_t)chunk_raw;
    conn->interval_ms = (int64_t)interval_raw;
    conn->chunk_sum = chunk_sum;
    conn->chunk_buf = chunk_buf;
    struct ConnArg *arg = (struct ConnArg *)malloc(sizeof *arg);
    if (arg == NULL) {
      close(cfd);
      continue;
    }
    arg->conn = conn;
    arg->conn_id = accepts;
    pthread_t tid;
    if (pthread_create(&tid, NULL, connection_thread, arg) != 0) {
      free(arg);
      close(cfd);
      continue;
    }
    pthread_detach(tid);
  }
  close(lfd);
  fprintf(stderr, "peer accepts %lu\n", accepts);
  free(chunk_buf);
  return 0;
}
