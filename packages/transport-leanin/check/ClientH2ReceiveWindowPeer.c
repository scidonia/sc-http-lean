/*
  Focused loopback peer for the HTTP/2 client receive-window behavior contract.

  Usage:
    client-h2-rw-peer --alpn h2|http1 --cert <pem> --key <pem>
        [--server-initial-window <n>] [--overflow-settings]

  The peer binds 127.0.0.1 on an ephemeral port, prints `PORT <n>` and `LISTENING`, and waits
  for loopback connections until a `STOP` line on standard input. It reaches no interface other
  than loopback and reads no clock. Standard-input control lines:
    STOP                    end the accept loop after joining connection threads
    COUNT                   answer `ACCEPT_COUNT <n>`
    RELEASE <name>          open every named gate (the connection threads wait on one condvar)
    GRANT <stream> <bytes>  send stream <stream> WINDOW_UPDATE <bytes> for a zero-window upload

  `--alpn h2` selects ALPN `h2` when offered and otherwise selects nothing; `--alpn http1`
  selects `http/1.1` when offered and otherwise selects nothing.

  HTTP/2 mode serves each connection concurrently until the client closes:
    * prints `ACCEPT <conn>`, `ALPN OFFERED ...`, `ALPN SELECTED ...`, `HANDSHAKE ok`,
      `PREFACE`, and `CLIENT_SETTINGS_INITIAL_WINDOW <n>` (or `default` when the client
      advertises no INITIAL_WINDOW_SIZE);
    * logs `CLIENT_CONN_WINDOW_UPDATE <increment>`, `CLIENT_STREAM_WINDOW_UPDATE <conn> <stream>
      <increment>`, `REQUEST <conn> <stream> <path>`, `CLIENT_DATA <conn> <stream> <bytes>`,
      `CLIENT_RST <stream> <code>`, `PEER_RESET <conn> <stream> <code>`,
      `CREDIT_WAIT <conn> <stream> <bytes>`, `UPLOAD_WAITING <conn> <stream>`,
      `GRANT_SENT <conn> <stream> <bytes>`, `UPLOAD_BYTES <conn> <stream> <bytes>`,
      `OVERFLOW_SENT <stream>`, and per-stream `STREAM_STATS <conn> <stream> <path> <sent>
      <data_frames> <update_count> <update_sum>` at connection close;
    * serves `/data/<n>` with a 200 response of <n> deterministic body octets (byte i is
      `i % 251`), enforced against the client's advertised SETTINGS_INITIAL_WINDOW_SIZE and
      its stream and connection WINDOW_UPDATE credit, in 16 KiB DATA frames;
    * serves `/hold` with 200 HEADERS and no END_STREAM, `/reset` with RST_STREAM code 7;
    * echoes the request body of `/upload...` as the 200 response body; with server initial
      stream window 0 it prints `UPLOAD_WAITING` and waits for a `GRANT` control line before
      sending one stream WINDOW_UPDATE;
    * with `--overflow-settings`, advertises server INITIAL_WINDOW_SIZE 0 and, on the first
      request HEADERS, sends a 31-bit stream WINDOW_UPDATE followed by SETTINGS
      INITIAL_WINDOW_SIZE 1.

  HTTP/1.1 mode serves keep-alive GET requests with a fixed `h1-ok` 200 body, prints
  `H1_REQUEST <conn> <path>`, and holds a `/gate/<name>` response until `RELEASE <name>`.

  Each mode exits 0 after STOP and joining all threads, printing `DONE`.
*/
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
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
  fprintf(stderr, "client-h2-rw-peer: ");
  va_start(args, format);
  vfprintf(stderr, format, args);
  va_end(args);
  fprintf(stderr, "\n");
  fflush(stderr);
  pthread_mutex_unlock(&out_lock);
}

/* ---- Control state (gates, upload grants, stop) ---- */

static pthread_mutex_t ctrl_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ctrl_cv = PTHREAD_COND_INITIALIZER;
static char gate_names[64][128];
static int gate_count = 0;
static int gate_all = 0;
static int stop_requested = 0;
static uint32_t grant_streams[64];
static size_t grant_amounts[64];
static int grant_count = 0;

static int gate_released_locked(const char *name) {
  if (gate_all)
    return 1;
  for (int i = 0; i < gate_count; i++)
    if (strcmp(gate_names[i], name) == 0)
      return 1;
  return 0;
}

static void gate_release(const char *name) {
  pthread_mutex_lock(&ctrl_lock);
  if (strcmp(name, "ALL") == 0)
    gate_all = 1;
  else if (!gate_released_locked(name) && gate_count < 64)
    snprintf(gate_names[gate_count++], sizeof gate_names[0], "%s", name);
  pthread_cond_broadcast(&ctrl_cv);
  pthread_mutex_unlock(&ctrl_lock);
}

static int gate_wait(const char *name) {
  pthread_mutex_lock(&ctrl_lock);
  while (!gate_released_locked(name) && !stop_requested)
    pthread_cond_wait(&ctrl_cv, &ctrl_lock);
  int ok = gate_released_locked(name) && !stop_requested;
  pthread_mutex_unlock(&ctrl_lock);
  return ok;
}

static void grant_set(uint32_t stream, size_t amount) {
  pthread_mutex_lock(&ctrl_lock);
  for (int i = 0; i < grant_count; i++) {
    if (grant_streams[i] == stream) {
      grant_amounts[i] += amount;
      pthread_cond_broadcast(&ctrl_cv);
      pthread_mutex_unlock(&ctrl_lock);
      return;
    }
  }
  if (grant_count < 64) {
    grant_streams[grant_count] = stream;
    grant_amounts[grant_count] = amount;
    grant_count++;
  }
  pthread_cond_broadcast(&ctrl_cv);
  pthread_mutex_unlock(&ctrl_lock);
}

static size_t grant_wait(uint32_t stream) {
  pthread_mutex_lock(&ctrl_lock);
  for (;;) {
    for (int i = 0; i < grant_count; i++) {
      if (grant_streams[i] == stream && grant_amounts[i] > 0) {
        size_t amount = grant_amounts[i];
        grant_amounts[i] = 0;
        pthread_mutex_unlock(&ctrl_lock);
        return amount;
      }
    }
    if (stop_requested) {
      pthread_mutex_unlock(&ctrl_lock);
      return 0;
    }
    pthread_cond_wait(&ctrl_cv, &ctrl_lock);
  }
}

/* ---- TLS and byte transport ---- */

typedef struct {
  char offered[256];
  char selected[64];
  int conn_id;
} AlpnObs;

typedef struct {
  int fd;
  SSL *ssl;
  int conn_id;
  int app_bytes;
} Conn;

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

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  const char *mode = (const char *)arg;
  AlpnObs *obs = (AlpnObs *)SSL_get_ex_data(ssl, alpn_ex_index);
  record_offered(obs, in, inlen);
  const char *choice = NULL;
  if (strcmp(mode, "h2") == 0) {
    if (offered_has(in, inlen, "h2"))
      choice = "h2";
  } else if (strcmp(mode, "http1") == 0) {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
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

static int conn_send_all(Conn *conn, const unsigned char *bytes, size_t length) {
  if (conn->ssl != NULL)
    return ssl_send_all(conn->ssl, bytes, length);
  while (length > 0) {
    ssize_t sent = send(conn->fd, bytes, length, MSG_NOSIGNAL);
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

static int conn_recv_some(Conn *conn, unsigned char *buffer, size_t capacity,
                          size_t *received) {
  for (;;) {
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

static void conn_close_tls(Conn *conn, int notify) {
  if (conn->ssl != NULL) {
    if (notify)
      SSL_shutdown(conn->ssl);
    SSL_free(conn->ssl);
    conn->ssl = NULL;
  }
  if (conn->fd >= 0) {
    close(conn->fd);
    conn->fd = -1;
  }
}

static int tls_accept_conn(SSL_CTX *ctx, int fd, int conn_id, Conn *conn, AlpnObs *obs) {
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

/* ---- HTTP/2 frame helpers ---- */

static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

static uint32_t read_u32(const unsigned char *bytes) {
  return ((uint32_t)bytes[0] << 24) | ((uint32_t)bytes[1] << 16) |
         ((uint32_t)bytes[2] << 8) | (uint32_t)bytes[3];
}

static size_t append_frame(unsigned char *out, unsigned type, unsigned flags,
                           uint32_t stream_id, const unsigned char *payload, size_t length) {
  out[0] = (unsigned char)((length >> 16) & 0xffu);
  out[1] = (unsigned char)((length >> 8) & 0xffu);
  out[2] = (unsigned char)(length & 0xffu);
  out[3] = (unsigned char)type;
  out[4] = (unsigned char)flags;
  out[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  out[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  out[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  out[8] = (unsigned char)(stream_id & 0xffu);
  if (length > 0)
    memcpy(out + 9, payload, length);
  return 9 + length;
}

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
  *length_out = length;
  return 0;
}

static int send_simple_frame(Conn *conn, unsigned type, unsigned flags, uint32_t stream_id,
                             const unsigned char *payload, size_t length) {
  unsigned char *frame = malloc(9 + length);
  if (frame == NULL)
    return -1;
  size_t used = append_frame(frame, type, flags, stream_id, payload, length);
  int result = conn_send_all(conn, frame, used);
  free(frame);
  return result;
}

static int send_settings(Conn *conn, uint16_t id, uint32_t value) {
  unsigned char payload[6];
  payload[0] = (unsigned char)(id >> 8);
  payload[1] = (unsigned char)(id & 0xff);
  payload[2] = (unsigned char)(value >> 24);
  payload[3] = (unsigned char)(value >> 16);
  payload[4] = (unsigned char)(value >> 8);
  payload[5] = (unsigned char)(value);
  return send_simple_frame(conn, FRAME_SETTINGS, 0, 0, payload, 6);
}

/* ---- Minimal HPACK :path decoding (literal / indexed static, no Huffman) ---- */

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
    } else {
      unsigned prefix = (first & 0x40u) != 0 ? 6 : 4;
      if ((first & 0x20u) != 0) {
        size_t table_size = 0;
        if (read_integer(block, length, &position, 5, &table_size) != 0)
          return -1;
        (void)table_size;
        continue;
      }
      size_t name_index = 0;
      if (read_integer(block, length, &position, prefix, &name_index) != 0)
        return -1;
      int is_path;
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

/* ---- HTTP/2 receive-window serving connection ---- */

#define MAX_STREAMS 64
#define MAX_UPLOAD 65536

typedef struct {
  int created;
  int cancelled;
  int head_only;
  int headers_sent;
  int upload_complete;
  int credit_wait_printed;
  uint32_t id;
  char path[256];
  size_t response_size;
  size_t sent;
  size_t data_frames;
  size_t update_count;
  size_t update_sum;
  uint32_t stream_credit;
  unsigned char *upload;
  size_t upload_len;
  size_t upload_cap;
  int upload_echo;
  int send_trailers;
  int gate_trailers;
  int trailers_sent;
  int trailers_ready_printed;
} Stream;

typedef struct {
  Conn conn;
  int conn_id;
  uint32_t server_initial_window;
  int overflow_settings;
  uint32_t conn_credit;
  uint32_t client_initial_window;
  int initial_window_seen;
  int overflow_sent;
  int release_trailers;
  Stream streams[MAX_STREAMS];
} H2Conn;

static int stream_index_by_id(H2Conn *h2, uint32_t id) {
  for (int i = 0; i < MAX_STREAMS; i++)
    if (h2->streams[i].created && h2->streams[i].id == id)
      return i;
  return -1;
}

static Stream *new_stream(H2Conn *h2, uint32_t id) {
  for (int i = 0; i < MAX_STREAMS; i++) {
    if (!h2->streams[i].created) {
      memset(&h2->streams[i], 0, sizeof h2->streams[i]);
      h2->streams[i].created = 1;
      h2->streams[i].id = id;
      h2->streams[i].stream_credit = h2->client_initial_window;
      return &h2->streams[i];
    }
  }
  return NULL;
}

static unsigned char pattern_byte(size_t index) {
  return (unsigned char)(index % 251);
}

static int send_h2_headers(H2Conn *h2, Stream *stream, int end_stream) {
  static const unsigned char status_ok[] = {0x88};
  unsigned flags = FLAG_END_HEADERS | (end_stream ? FLAG_END_STREAM : 0);
  if (send_simple_frame(&h2->conn, FRAME_HEADERS, flags, stream->id, status_ok,
                        sizeof status_ok) != 0)
    return -1;
  stream->headers_sent = 1;
  return 0;
}

static int maybe_send_trailers(H2Conn *h2, Stream *stream) {
  if (!stream->send_trailers || stream->trailers_sent)
    return 0;
  if (stream->gate_trailers &&
      (!h2->release_trailers || stream->update_sum < stream->response_size)) {
    if (!stream->trailers_ready_printed) {
      stream->trailers_ready_printed = 1;
      out_line("TRAILERS_READY %d %u\n", h2->conn_id, stream->id);
    }
    return 0;
  }
  static const unsigned char trailers[] = {
    0x00, 0x05, 'x', '-', 'e', 'n', 'd', 0x03, 'y', 'e', 's'};
  if (send_simple_frame(&h2->conn, FRAME_HEADERS,
                        FLAG_END_HEADERS | FLAG_END_STREAM, stream->id,
                        trailers, sizeof trailers) != 0)
    return -1;
  stream->trailers_sent = 1;
  return 0;
}

static int pump_responses(H2Conn *h2) {
  unsigned char chunk[16384];
  for (int i = 0; i < MAX_STREAMS; i++) {
    Stream *stream = &h2->streams[i];
    if (!stream->created || stream->cancelled || stream->head_only || !stream->headers_sent ||
        (stream->upload_echo && !stream->upload_complete))
      continue;
    if (stream->sent >= stream->response_size) {
      if (maybe_send_trailers(h2, stream) != 0)
        return -1;
      continue;
    }
    for (;;) {
      if (stream->sent >= stream->response_size) {
        if (maybe_send_trailers(h2, stream) != 0)
          return -1;
        break;
      }
      uint32_t stream_credit = stream->stream_credit;
      uint32_t conn_credit = h2->conn_credit;
      size_t remaining = stream->response_size - stream->sent;
      size_t length = remaining < 16384 ? remaining : 16384;
      if ((size_t)stream_credit < length || (size_t)conn_credit < length) {
        if (!stream->credit_wait_printed && (stream_credit == 0 || conn_credit == 0)) {
          stream->credit_wait_printed = 1;
          out_line("CREDIT_WAIT %d %u %zu\n", h2->conn_id, stream->id, stream->sent);
        }
        break;
      }
      for (size_t j = 0; j < length; j++) {
        if (stream->upload_echo && stream->upload != NULL && stream->sent + j < stream->upload_len)
          chunk[j] = stream->upload[stream->sent + j];
        else
          chunk[j] = pattern_byte(stream->sent + j);
      }
      int last = stream->sent + length >= stream->response_size;
      int end_stream = last && !stream->send_trailers;
      if (send_simple_frame(&h2->conn, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0,
                            stream->id, chunk, length) != 0)
        return -1;
      stream->sent += length;
      stream->data_frames++;
      stream->stream_credit -= (uint32_t)length;
      h2->conn_credit -= (uint32_t)length;
      if (last) {
        if (maybe_send_trailers(h2, stream) != 0)
          return -1;
        break;
      }
    }
  }
  return 0;
}

static int parse_response_size(const char *path, size_t *out, int *trailers, int *gate) {
  const char *rest = NULL;
  *gate = 0;
  if (strncmp(path, "/data/", 6) == 0) {
    rest = path + 6;
    *trailers = 0;
  } else if (strncmp(path, "/trailers/", 10) == 0) {
    rest = path + 10;
    *trailers = 1;
  } else if (strncmp(path, "/gated/", 7) == 0) {
    rest = path + 7;
    *trailers = 1;
    *gate = 1;
  } else {
    return -1;
  }
  char *end = NULL;
  unsigned long value = strtoul(rest, &end, 10);
  if (end == rest || *end != '\0')
    return -1;
  *out = (size_t)value;
  return 0;
}

static int h2_read_preface(H2Conn *h2) {
  unsigned char preface[24];
  if (conn_recv_exact(&h2->conn, preface, sizeof preface) != 0) {
    fail_line("connection %d closed before the client preface", h2->conn_id);
    return -1;
  }
  if (memcmp(preface, client_preface, sizeof client_preface) != 0) {
    fail_line("connection %d first 24 octets are not the HTTP/2 client preface", h2->conn_id);
    return -1;
  }
  out_line("PREFACE\n");
  unsigned char header[9];
  unsigned char *payload = NULL;
  size_t length = 0;
  if (read_frame(&h2->conn, header, &payload, &length) != 0) {
    fail_line("connection %d closed before client SETTINGS", h2->conn_id);
    return -1;
  }
  if (header[3] != FRAME_SETTINGS || (header[4] & FLAG_ACK) != 0) {
    free(payload);
    fail_line("connection %d first frame is not client SETTINGS", h2->conn_id);
    return -1;
  }
  h2->client_initial_window = 65535;
  int saw_window = 0;
  for (size_t offset = 0; offset + 6 <= length; offset += 6) {
    uint16_t id = (uint16_t)((payload[offset] << 8) | payload[offset + 1]);
    uint32_t value = read_u32(payload + offset + 2);
    if (id == 4) {
      h2->client_initial_window = value;
      saw_window = 1;
    }
  }
  h2->initial_window_seen = saw_window;
  if (saw_window)
    out_line("CLIENT_SETTINGS_INITIAL_WINDOW %u\n", (unsigned)h2->client_initial_window);
  else
    out_line("CLIENT_SETTINGS_INITIAL_WINDOW default\n");
  free(payload);
  if (send_settings(&h2->conn, 4, h2->server_initial_window) != 0)
    return -1;
  if (send_simple_frame(&h2->conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0) != 0)
    return -1;
  return 0;
}

static int h2_serve_connection(SSL_CTX *ctx, int fd, int conn_id, const char *alpn_mode,
                               uint32_t server_initial_window, int overflow_settings) {
  H2Conn h2;
  memset(&h2, 0, sizeof h2);
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, &h2.conn, &obs)) {
    conn_close_tls(&h2.conn, 0);
    return 0;
  }
  if (strcmp(obs.selected, "h2") != 0) {
    unsigned char drain[1024];
    size_t got = 0;
    int total = 0;
    while (conn_recv_some(&h2.conn, drain, sizeof drain, &got))
      total += (int)got;
    out_line("APPBYTES %d\n", total);
    out_line("CLOSE %d\n", conn_id);
    conn_close_tls(&h2.conn, 0);
    return 0;
  }
  (void)alpn_mode;
  h2.conn_id = conn_id;
  h2.server_initial_window = server_initial_window;
  h2.overflow_settings = overflow_settings;
  h2.conn_credit = 65535;
  if (h2_read_preface(&h2) != 0) {
    conn_close_tls(&h2.conn, 0);
    return -1;
  }
  int result = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(&h2.conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream_id = frame_stream_id(header);
    if (type == FRAME_HEADERS) {
      if (!(flags & FLAG_END_HEADERS) || stream_id == 0 || (stream_id & 1u) == 0) {
        fail_line("connection %d invalid request HEADERS on stream %u", conn_id, stream_id);
        free(payload);
        result = -1;
        break;
      }
      char path[256];
      if (decode_path(payload, length, path, sizeof path) != 0) {
        fail_line("connection %d could not decode request path on stream %u", conn_id,
                  stream_id);
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      payload = NULL;
      Stream *stream = new_stream(&h2, stream_id);
      if (stream == NULL) {
        fail_line("connection %d has no stream slot for %u", conn_id, stream_id);
        result = -1;
        break;
      }
      snprintf(stream->path, sizeof stream->path, "%s", path);
      out_line("REQUEST %d %u %s\n", conn_id, stream_id, path);
      int request_end_stream = (flags & FLAG_END_STREAM) != 0;
      if (strncmp(path, "/upload", 7) == 0) {
        stream->upload_echo = 1;
        stream->upload_cap = 4096;
        stream->upload = malloc(stream->upload_cap);
        if (stream->upload == NULL) {
          result = -1;
          break;
        }
        if (!request_end_stream && h2.server_initial_window == 0) {
          out_line("UPLOAD_WAITING %d %u\n", conn_id, stream_id);
          size_t amount = grant_wait(stream_id);
          if (amount == 0) {
            stream->cancelled = 1;
          } else {
            unsigned char wu[4] = {(unsigned char)(amount >> 24), (unsigned char)(amount >> 16),
                                   (unsigned char)(amount >> 8), (unsigned char)amount};
            if (send_simple_frame(&h2.conn, FRAME_WINDOW_UPDATE, 0, stream_id, wu, 4) != 0) {
              result = -1;
              break;
            }
            out_line("GRANT_SENT %d %u %zu\n", conn_id, stream_id, amount);
          }
        }
        if (request_end_stream) {
          stream->upload_complete = 1;
          stream->response_size = 0;
          if (send_h2_headers(&h2, stream, 1) != 0) {
            result = -1;
            break;
          }
        }
        continue;
      }
      if (strcmp(path, "/reset") == 0) {
        unsigned char rst[4] = {0, 0, 0, 7};
        if (send_simple_frame(&h2.conn, FRAME_RST_STREAM, 0, stream_id, rst, 4) != 0) {
          result = -1;
          break;
        }
        out_line("PEER_RESET %d %u 7\n", conn_id, stream_id);
        stream->cancelled = 1;
        continue;
      }
      if (strcmp(path, "/hold") == 0) {
        stream->head_only = 1;
        if (send_h2_headers(&h2, stream, 0) != 0) {
          result = -1;
          break;
        }
        continue;
      }
      if (strcmp(path, "/release") == 0) {
        h2.release_trailers = 1;
        if (pump_responses(&h2) != 0) {
          result = -1;
          break;
        }
        stream->response_size = 1024;
        if (send_h2_headers(&h2, stream, 0) != 0 || pump_responses(&h2) != 0) {
          result = -1;
          break;
        }
        continue;
      }
      if (h2.overflow_settings && !h2.overflow_sent) {
        h2.overflow_sent = 1;
        unsigned char wu[4] = {0x7f, 0xff, 0xff, 0xff};
        if (send_simple_frame(&h2.conn, FRAME_WINDOW_UPDATE, 0, stream_id, wu, 4) != 0 ||
            send_settings(&h2.conn, 4, 1) != 0) {
          result = -1;
          break;
        }
        out_line("OVERFLOW_SENT %u\n", stream_id);
        continue;
      }
      size_t size = 0;
      int trailers = 0;
      int gate = 0;
      if (parse_response_size(path, &size, &trailers, &gate) != 0) {
        fail_line("connection %d unknown path %s", conn_id, path);
        result = -1;
        break;
      }
      stream->response_size = size;
      stream->send_trailers = trailers;
      stream->gate_trailers = gate;
      if (send_h2_headers(&h2, stream, size == 0 && trailers == 0) != 0) {
        result = -1;
        break;
      }
      if (pump_responses(&h2) != 0) {
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_DATA) {
      int index = stream_index_by_id(&h2, stream_id);
      if (index >= 0) {
        Stream *stream = &h2.streams[index];
        out_line("CLIENT_DATA %d %u %zu\n", conn_id, stream_id, length);
        if (stream->upload != NULL) {
          while (stream->upload_len + length > stream->upload_cap) {
            size_t next = stream->upload_cap * 2;
            if (next > MAX_UPLOAD)
              next = MAX_UPLOAD;
            unsigned char *grown = realloc(stream->upload, next);
            if (grown == NULL)
              break;
            stream->upload = grown;
            stream->upload_cap = next;
          }
          size_t room = stream->upload_cap - stream->upload_len;
          size_t take = length < room ? length : room;
          memcpy(stream->upload + stream->upload_len, payload, take);
          stream->upload_len += take;
        }
        if (flags & FLAG_END_STREAM) {
          stream->upload_complete = 1;
          out_line("UPLOAD_BYTES %d %u %zu\n", conn_id, stream_id, stream->upload_len);
          stream->response_size = stream->upload_len;
          if (send_h2_headers(&h2, stream, stream->response_size == 0) != 0 ||
              pump_responses(&h2) != 0) {
            free(payload);
            result = -1;
            break;
          }
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE && length == 4) {
      uint32_t increment = read_u32(payload) & 0x7fffffffu;
      if (stream_id == 0) {
        h2.conn_credit += increment;
        out_line("CLIENT_CONN_WINDOW_UPDATE %u\n", (unsigned)increment);
      } else {
        int index = stream_index_by_id(&h2, stream_id);
        if (index >= 0) {
          Stream *stream = &h2.streams[index];
          stream->stream_credit += increment;
          stream->update_count++;
          stream->update_sum += increment;
          out_line("CLIENT_STREAM_WINDOW_UPDATE %d %u %u\n", conn_id, stream_id,
                   (unsigned)increment);
        }
      }
      free(payload);
      if (pump_responses(&h2) != 0) {
        result = -1;
        break;
      }
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t code = length >= 4 ? read_u32(payload) : 0;
      out_line("CLIENT_RST %u %u\n", stream_id, code);
      int index = stream_index_by_id(&h2, stream_id);
      if (index >= 0)
        h2.streams[index].cancelled = 1;
      free(payload);
      continue;
    }
    if (type == FRAME_SETTINGS) {
      if (!(flags & FLAG_ACK)) {
        for (size_t offset = 0; offset + 6 <= length; offset += 6) {
          uint16_t id = (uint16_t)((payload[offset] << 8) | payload[offset + 1]);
          uint32_t value = read_u32(payload + offset + 2);
          if (id == 4) {
            int64_t delta = (int64_t)value - (int64_t)h2.client_initial_window;
            h2.client_initial_window = value;
            for (int i = 0; i < MAX_STREAMS; i++)
              if (h2.streams[i].created) {
                int64_t next = (int64_t)h2.streams[i].stream_credit + delta;
                h2.streams[i].stream_credit = next < 0 ? 0 : (uint32_t)next;
              }
          }
        }
        if (send_simple_frame(&h2.conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0) != 0) {
          free(payload);
          result = -1;
          break;
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_PING && !(flags & FLAG_ACK) && length == 8) {
      if (send_simple_frame(&h2.conn, FRAME_PING, FLAG_ACK, 0, payload, 8) != 0) {
        free(payload);
        result = -1;
        break;
      }
      free(payload);
      continue;
    }
    if (type == FRAME_GOAWAY) {
      free(payload);
      continue;
    }
    free(payload);
  }
  for (int i = 0; i < MAX_STREAMS; i++) {
    Stream *stream = &h2.streams[i];
    if (!stream->created)
      continue;
    out_line("STREAM_STATS %d %u %s %zu %zu %zu %zu\n", conn_id, stream->id, stream->path,
             stream->sent, stream->data_frames, stream->update_count, stream->update_sum);
    free(stream->upload);
    stream->upload = NULL;
  }
  out_line("APPBYTES %d\n", h2.conn.app_bytes);
  out_line("CLOSE %d\n", conn_id);
  conn_close_tls(&h2.conn, 1);
  return result;
}

/* ---- HTTP/1.1 serving connection ---- */

static int h1_serve_connection(SSL_CTX *ctx, int fd, int conn_id) {
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, &conn, &obs)) {
    conn_close_tls(&conn, 0);
    return 0;
  }
  if (strcmp(obs.selected, "http/1.1") != 0) {
    unsigned char drain[1024];
    size_t got = 0;
    int total = 0;
    while (conn_recv_some(&conn, drain, sizeof drain, &got))
      total += (int)got;
    out_line("APPBYTES %d\n", total);
    out_line("CLOSE %d\n", conn_id);
    conn_close_tls(&conn, 0);
    return 0;
  }
  int result = 0;
  for (;;) {
    unsigned char head[8192];
    size_t used = 0;
    int done = 0;
    while (!done && used < sizeof head) {
      size_t got = 0;
      if (!conn_recv_some(&conn, head + used, 1, &got))
        break;
      used += got;
      if (used >= 4 && memcmp(head + used - 4, "\r\n\r\n", 4) == 0)
        done = 1;
    }
    if (!done)
      break;
    head[used] = '\0';
    char *line_end = strstr((char *)head, "\r\n");
    if (line_end == NULL) {
      result = -1;
      break;
    }
    *line_end = '\0';
    char method[32];
    char target[512];
    if (sscanf((char *)head, "%31s %511s", method, target) != 2) {
      fail_line("connection %d could not parse HTTP/1.1 request line", conn_id);
      result = -1;
      break;
    }
    out_line("H1_REQUEST %d %s\n", conn_id, target);
    if (strncmp(target, "/gate/", 6) == 0) {
      const char *name = target + 6;
      out_line("H1_HELD %d %s\n", conn_id, name);
      if (!gate_wait(name)) {
        result = -1;
        break;
      }
      out_line("H1_GATE_OPEN %d %s\n", conn_id, name);
    }
    static const char body[] = "h1-ok";
    char response[512];
    int response_len = snprintf(response, sizeof response,
      "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nContent-Type: text/plain\r\n"
      "Connection: keep-alive\r\n\r\n%s",
      strlen(body), body);
    if (response_len <= 0 || (size_t)response_len >= sizeof response ||
        conn_send_all(&conn, (const unsigned char *)response, (size_t)response_len) != 0) {
      fail_line("connection %d sending HTTP/1.1 response failed", conn_id);
      result = -1;
      break;
    }
  }
  out_line("APPBYTES %d\n", conn.app_bytes);
  out_line("CLOSE %d\n", conn_id);
  conn_close_tls(&conn, 1);
  return result;
}

/* ---- Connection thread and accept/control loop ---- */

typedef struct {
  SSL_CTX *ctx;
  int fd;
  int conn_id;
  const char *alpn_mode;
  uint32_t server_initial_window;
  int overflow_settings;
  int ok;
} ServeArg;

static void *serve_thread(void *raw) {
  ServeArg *arg = (ServeArg *)raw;
  if (strcmp(arg->alpn_mode, "h2") == 0)
    arg->ok = h2_serve_connection(arg->ctx, arg->fd, arg->conn_id, arg->alpn_mode,
                                  arg->server_initial_window, arg->overflow_settings) == 0;
  else
    arg->ok = h1_serve_connection(arg->ctx, arg->fd, arg->conn_id) == 0;
  return NULL;
}

static int handle_control_line(const char *line, int *accepted_count) {
  if (strncmp(line, "STOP", 4) == 0) {
    pthread_mutex_lock(&ctrl_lock);
    stop_requested = 1;
    pthread_cond_broadcast(&ctrl_cv);
    pthread_mutex_unlock(&ctrl_lock);
    return -1;
  }
  if (strncmp(line, "COUNT", 5) == 0) {
    out_line("ACCEPT_COUNT %d\n", *accepted_count);
    return 0;
  }
  if (strncmp(line, "RELEASE ", 8) == 0) {
    gate_release(line + 8);
    return 0;
  }
  if (strncmp(line, "GRANT ", 6) == 0) {
    unsigned long stream = 0;
    unsigned long amount = 0;
    if (sscanf(line + 6, "%lu %lu", &stream, &amount) == 2)
      grant_set((uint32_t)stream, (size_t)amount);
    return 0;
  }
  return 0;
}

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
      return -2;
    }
    if ((fds[1].revents & POLLIN) != 0) {
      int fd = accept(listener, NULL, NULL);
      if (fd < 0) {
        if (errno == EINTR)
          continue;
        return -2;
      }
      return fd;
    }
    if ((fds[0].revents & (POLLIN | POLLHUP)) != 0) {
      char line[128];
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
      while (used > 0 && (line[used - 1] == '\r' || line[used - 1] == ' '))
        line[--used] = '\0';
      int handled = handle_control_line(line, accepted_count);
      if (handled == -1)
        return -1;
    }
  }
}

static SSL_CTX *make_tls_context(const char *cert, const char *key, const char *alpn_mode) {
  SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
  if (ctx == NULL) {
    fail_line("SSL_CTX_new failed");
    return NULL;
  }
  if (SSL_CTX_use_certificate_file(ctx, cert, SSL_FILETYPE_PEM) != 1 ||
      SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1) {
    fail_line("could not load certificate/key pair");
    SSL_CTX_free(ctx);
    return NULL;
  }
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select_cb, (void *)alpn_mode);
  return ctx;
}

int main(int argc, char **argv) {
  const char *alpn_mode = NULL;
  const char *cert = NULL;
  const char *key = NULL;
  uint32_t server_initial_window = 65535;
  int overflow_settings = 0;
  for (int index = 1; index < argc; index++) {
    if (strcmp(argv[index], "--alpn") == 0 && index + 1 < argc)
      alpn_mode = argv[++index];
    else if (strcmp(argv[index], "--cert") == 0 && index + 1 < argc)
      cert = argv[++index];
    else if (strcmp(argv[index], "--key") == 0 && index + 1 < argc)
      key = argv[++index];
    else if (strcmp(argv[index], "--server-initial-window") == 0 && index + 1 < argc) {
      char *end = NULL;
      unsigned long value = strtoul(argv[++index], &end, 10);
      if (end == argv[index] || *end != '\0' || value > 2147483647ul) {
        fail_line("invalid --server-initial-window value");
        return 2;
      }
      server_initial_window = (uint32_t)value;
    } else if (strcmp(argv[index], "--overflow-settings") == 0)
      overflow_settings = 1;
    else {
      fail_line("unknown argument %s", argv[index]);
      return 2;
    }
  }
  if (alpn_mode == NULL || cert == NULL || key == NULL ||
      (strcmp(alpn_mode, "h2") != 0 && strcmp(alpn_mode, "http1") != 0)) {
    fail_line("usage: client-h2-rw-peer --alpn h2|http1 --cert <pem> --key <pem> "
              "[--server-initial-window <n>] [--overflow-settings]");
    return 2;
  }
  if (overflow_settings)
    server_initial_window = 0;
  signal(SIGPIPE, SIG_IGN);
  alpn_ex_index = SSL_get_ex_new_index(0, NULL, NULL, NULL, NULL);
  if (alpn_ex_index < 0) {
    fail_line("SSL_get_ex_new_index failed");
    return 1;
  }
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("client-h2-rw-peer: socket");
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
    perror("client-h2-rw-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 64) != 0) {
    perror("client-h2-rw-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("client-h2-rw-peer: getsockname");
    close(listener);
    return 1;
  }
  out_line("PORT %u\n", (unsigned)ntohs(address.sin_port));
  out_line("LISTENING\n");

  SSL_CTX *ctx = make_tls_context(cert, key, alpn_mode);
  if (ctx == NULL) {
    close(listener);
    return 1;
  }
  int result = 0;
  pthread_t threads[64];
  ServeArg *args[64] = {0};
  int thread_count = 0;
  int accepted_count = 0;
  while (thread_count < 64) {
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
    arg->conn_id = thread_count;
    arg->alpn_mode = alpn_mode;
    arg->server_initial_window = server_initial_window;
    arg->overflow_settings = overflow_settings;
    arg->ok = 0;
    if (pthread_create(&threads[thread_count], NULL, serve_thread, arg) != 0) {
      free(arg);
      close(fd);
      result = -1;
      break;
    }
    args[thread_count] = arg;
    thread_count++;
    accepted_count = thread_count;
  }
  for (int index = 0; index < thread_count; index++) {
    pthread_join(threads[index], NULL);
    if (!args[index]->ok) {
      fail_line("connection %d failed its wire validation", args[index]->conn_id);
      result = -1;
    }
    free(args[index]);
  }
  close(listener);
  SSL_CTX_free(ctx);
  if (result == 0)
    out_line("DONE\n");
  return result == 0 ? 0 : 1;
}
