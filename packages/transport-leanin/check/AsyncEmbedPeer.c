/*
 * Focused loopback TLS peer for the async shared-Executor embedding contract.
 *
 * The peer binds only 127.0.0.1 on an ephemeral port, prints `PORT <n>` followed by
 * `LISTENING`, and serves concurrent connections in detached threads so that connection
 * threads and control commands make progress independently. On standard input it accepts:
 *
 *   COUNT              print `ACCEPT_COUNT <n>`, flush
 *   RELEASE <name>     release every gate named <name> (or all gates for `ALL`)
 *   STOP               print `DONE`, flush, and exit cleanly
 *
 * Modes (`<mode>` positional or `--mode <mode>`):
 *
 *   h2                 TLS ALPN server selecting `h2` when offered; HTTP/2 server.
 *   h2-goaway          TLS ALPN server selecting `h2`; on connection 0 the first request
 *                      stream is answered normally and the second request HEADERS triggers
 *                      GOAWAY(lastStreamId = first stream id, error code 11); the second
 *                      stream is left unprocessed (no response). Connection 1 and later
 *                      serve normally as a replacement connection.
 *   h1                 TLS ALPN server selecting `http/1.1` when offered; an offer without
 *                      `http/1.1` leaves ALPN unselected and is served as HTTP/1.1.
 *   h1-only            TLS ALPN server selecting `http/1.1` when offered; an ALPN offer
 *                      without `http/1.1` (including h2-only) fails the handshake with a
 *                      fatal no_application_protocol alert and zero application bytes.
 *                      A client offering no ALPN is served as HTTP/1.1.
 *
 * Arguments:
 *   <mode> --cert <pem> --key <pem>
 *
 * Path handlers (both HTTP/1.1 and HTTP/2; H2 responses respect flow-control credit):
 *
 *   /page/<tag>       200, `content-length: 4096`, `x-peer-tag: <tag>`, body of 4096
 *                     octets equal to `tag` repeated (tag defaults to `page`).
 *   /small/<tag>      same 4 KiB deterministic body as /page/<tag>.
 *   /large/<mib>/<tag>
 *                     200, `content-length: <mib>*1048576`, `x-peer-tag: <tag>`, body of
 *                     mib MiB with byte i equal to tag[i % len(tag)] (`tag` defaults to
 *                     `large`). HTTP/2 streams DATA frames within the client's connection
 *                     and stream send windows and 16 KiB frame cap.
 *   /gate/<name>/<tag>
 *                     request logged as `HELD <name> <stream>`; response withheld until
 *                     stdin `RELEASE <name>`, then logged as `GATE_OPEN <name> <stream>`
 *                     and sent with the 4 KiB repeated-`tag` body and `x-peer-gate: <name>`.
 *                     Sibling streams/connections progress while the gate is held.
 *   /reset/<tag>      H2 only: peer sends RST_STREAM code 7 on this request stream and logs
 *                     `RST_SENT <stream> 7`; siblings continue. Under H1 the default
 *                     path-bound response is served.
 *   <other>           200 with the request path without its leading `/` as the body
 *                     (deterministic default; legacy path-bound response).
 *
 * Client RST_STREAM frames are logged as `CLIENT_RST <stream> <code>` (cancel and deadline
 * rows observe CANCEL code 8) and stop any further response bytes on that stream. Request
 * events are logged as `REQUEST <conn> <stream> <path>` (stream 0 for HTTP/1.1);
 * `RESPONSE <conn> <stream> <path> <length>` is logged when a response body's final frame is
 * queued. Every connection logs `ACCEPT <id>`, `ALPN OFFERED <list|->`,
 * `ALPN SELECTED <proto|none>`, `HANDSHAKE <ok|failed>`, and on close `CLOSE <id>`. A failed
 * handshake logs `APPBYTES 0`, `NO_PREFACE`, `NO_REQUEST`, and `CLOSE <id>`.
 *
 * The peer is deterministic and uses no clock or sleep: gates wait on a condition variable
 * and HTTP/2 connection loops wake through a per-connection pipe.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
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
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#define FRAME_DATA 0x0
#define FRAME_HEADERS 0x1
#define FRAME_RST_STREAM 0x3
#define FRAME_SETTINGS 0x4
#define FRAME_PING 0x6
#define FRAME_GOAWAY 0x7
#define FRAME_WINDOW_UPDATE 0x8
#define FLAG_ACK 0x1
#define FLAG_END_STREAM 0x1
#define FLAG_END_HEADERS 0x4
#define CANCEL_CODE 8u
#define H2_MAX_STREAMS 256
#define H2_MAX_FRAME 16384
#define H2_OUT_CAP (512u * 1024u)

static const unsigned char client_preface[24] = {
  'P', 'R', 'I', ' ', '*', ' ', 'H', 'T', 'T', 'P', '/', '2', '.', '0',
  '\r', '\n', '\r', '\n', 'S', 'M', '\r', '\n', '\r', '\n'
};

static pthread_mutex_t out_lock = PTHREAD_MUTEX_INITIALIZER;
static int alpn_ex_index = -1;
static const char *g_mode = NULL;
static volatile int g_stopping = 0;

static void out_line(const char *format, ...) {
  va_list args;
  pthread_mutex_lock(&out_lock);
  va_start(args, format);
  vprintf(format, args);
  va_end(args);
  printf("\n");
  fflush(stdout);
  pthread_mutex_unlock(&out_lock);
}

static void fail_line(const char *format, ...) {
  va_list args;
  pthread_mutex_lock(&out_lock);
  fprintf(stderr, "async-embed-peer: ");
  va_start(args, format);
  vfprintf(stderr, format, args);
  va_end(args);
  fprintf(stderr, "\n");
  fflush(stderr);
  pthread_mutex_unlock(&out_lock);
}

/* ---- Wake pipes for HTTP/2 connection loops ---- */

static pthread_mutex_t wake_lock = PTHREAD_MUTEX_INITIALIZER;
static int wake_fds[128];
static int wake_count = 0;

static void wake_register(int fd) {
  pthread_mutex_lock(&wake_lock);
  if (wake_count < 128)
    wake_fds[wake_count++] = fd;
  pthread_mutex_unlock(&wake_lock);
}

static void wake_unregister(int fd) {
  pthread_mutex_lock(&wake_lock);
  for (int i = 0; i < wake_count; i++) {
    if (wake_fds[i] == fd) {
      wake_fds[i] = wake_fds[--wake_count];
      break;
    }
  }
  pthread_mutex_unlock(&wake_lock);
}

static void wake_all_connections(void) {
  pthread_mutex_lock(&wake_lock);
  for (int i = 0; i < wake_count; i++) {
    char byte = 'w';
    ssize_t ignored = write(wake_fds[i], &byte, 1);
    (void)ignored;
  }
  pthread_mutex_unlock(&wake_lock);
}

/* ---- Named deterministic gates ---- */

static pthread_mutex_t gate_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t gate_cond = PTHREAD_COND_INITIALIZER;
static char gate_names[128][64];
static int gate_name_count = 0;
static int gate_all = 0;

static int gate_released_locked(const char *name) {
  if (gate_all)
    return 1;
  for (int i = 0; i < gate_name_count; i++) {
    if (strcmp(gate_names[i], name) == 0)
      return 1;
  }
  return 0;
}

static int gate_is_released(const char *name) {
  pthread_mutex_lock(&gate_lock);
  int released = gate_released_locked(name);
  pthread_mutex_unlock(&gate_lock);
  return released;
}

static void gate_release(const char *name) {
  pthread_mutex_lock(&gate_lock);
  if (strcmp(name, "ALL") == 0) {
    gate_all = 1;
  } else if (!gate_released_locked(name) && gate_name_count < 128) {
    snprintf(gate_names[gate_name_count], sizeof gate_names[gate_name_count], "%.63s", name);
    gate_name_count++;
  }
  pthread_cond_broadcast(&gate_cond);
  pthread_mutex_unlock(&gate_lock);
  wake_all_connections();
}

/* Wait for gate `name`, or return 0 when the peer is stopping. */
static int wait_gate_blocking(const char *name) {
  pthread_mutex_lock(&gate_lock);
  while (!gate_released_locked(name) && !g_stopping)
    pthread_cond_wait(&gate_cond, &gate_lock);
  int released = gate_released_locked(name);
  pthread_mutex_unlock(&gate_lock);
  return released;
}

/* ---- ALPN capture and selection ---- */

typedef struct {
  char offered[160];
  char selected[32];
} AlpnObs;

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
  size_t used = 0;
  obs->offered[0] = '\0';
  size_t pos = 0;
  int first = 1;
  while (pos < inlen) {
    size_t length = in[pos++];
    if (length > inlen - pos)
      break;
    if (!first && used + 1 < sizeof obs->offered)
      obs->offered[used++] = ',';
    if (used + length < sizeof obs->offered) {
      memcpy(obs->offered + used, in + pos, length);
      used += length;
    }
    first = 0;
    pos += length;
  }
  obs->offered[used] = '\0';
}

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  (void)arg;
  AlpnObs *obs = (AlpnObs *)SSL_get_ex_data(ssl, alpn_ex_index);
  record_offered(obs, in, inlen);
  const char *mode = g_mode != NULL ? g_mode : "h2";
  const char *choice = NULL;
  if (strcmp(mode, "h2") == 0 || strcmp(mode, "h2-goaway") == 0) {
    if (offered_has(in, inlen, "h2"))
      choice = "h2";
  } else {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
    else if (strcmp(mode, "h1-only") == 0 && inlen > 0)
      return SSL_TLSEXT_ERR_ALERT_FATAL;
  }
  if (choice == NULL)
    return SSL_TLSEXT_ERR_NOACK;
  if (obs != NULL)
    snprintf(obs->selected, sizeof obs->selected, "%s", choice);
  *out = (const unsigned char *)choice;
  *outlen = (unsigned char)strlen(choice);
  return SSL_TLSEXT_ERR_OK;
}

/* ---- Pattern and path parsing ---- */

typedef struct {
  int is_gate;
  int is_reset;
  char gate[64];
  char tag[160];
  char pattern[512];
  uint64_t total;
} PathSpec;

static void copy_str(char *dst, size_t cap, const char *src, size_t len) {
  if (len >= cap)
    len = cap - 1;
  memcpy(dst, src, len);
  dst[len] = '\0';
}

static void parse_path(const char *path, PathSpec *spec) {
  memset(spec, 0, sizeof *spec);
  const char *start = path[0] == '/' ? path + 1 : path;
  if (strncmp(path, "/page/", 6) == 0 || strncmp(path, "/small/", 7) == 0) {
    const char *tag = strncmp(path, "/page/", 6) == 0 ? path + 6 : path + 7;
    copy_str(spec->tag, sizeof spec->tag, tag, strlen(tag));
    if (spec->tag[0] == '\0')
      snprintf(spec->tag, sizeof spec->tag, "page");
    snprintf(spec->pattern, sizeof spec->pattern, "%s", spec->tag);
    spec->total = 4096;
    return;
  }
  if (strncmp(path, "/large/", 7) == 0) {
    const char *rest = path + 7;
    const char *slash = strchr(rest, '/');
    if (slash != NULL) {
      char digits[16];
      size_t count = (size_t)(slash - rest);
      if (count > 0 && count < sizeof digits) {
        memcpy(digits, rest, count);
        digits[count] = '\0';
        char *end = NULL;
        unsigned long mib = strtoul(digits, &end, 10);
        if (end != NULL && *end == '\0' && mib > 0 && mib <= 256) {
          const char *tag = slash + 1;
          copy_str(spec->tag, sizeof spec->tag, tag, strlen(tag));
          if (spec->tag[0] == '\0')
            snprintf(spec->tag, sizeof spec->tag, "large");
          snprintf(spec->pattern, sizeof spec->pattern, "%s", spec->tag);
          spec->total = (uint64_t)mib * 1024ull * 1024ull;
          return;
        }
      }
    }
  }
  if (strncmp(path, "/gate/", 6) == 0) {
    const char *rest = path + 6;
    const char *slash = strchr(rest, '/');
    if (slash != NULL && slash > rest) {
      copy_str(spec->gate, sizeof spec->gate, rest, (size_t)(slash - rest));
      const char *tag = slash + 1;
      copy_str(spec->tag, sizeof spec->tag, tag, strlen(tag));
      if (spec->tag[0] == '\0')
        snprintf(spec->tag, sizeof spec->tag, "gate");
      snprintf(spec->pattern, sizeof spec->pattern, "%s", spec->tag);
      spec->total = 4096;
      spec->is_gate = 1;
      return;
    }
  }
  if (strncmp(path, "/reset/", 7) == 0) {
    const char *tag = path + 7;
    copy_str(spec->tag, sizeof spec->tag, tag, strlen(tag));
    spec->is_reset = 1;
  }
  copy_str(spec->tag, sizeof spec->tag, start, strlen(start));
  snprintf(spec->pattern, sizeof spec->pattern, "%s", spec->tag);
  spec->total = (uint64_t)strlen(spec->pattern);
}

static void fill_pattern(unsigned char *dst, size_t length, const char *pattern,
                         uint64_t offset) {
  size_t period = strlen(pattern);
  if (period == 0) {
    memset(dst, 0, length);
    return;
  }
  size_t index = (size_t)(offset % period);
  for (size_t i = 0; i < length; i++) {
    dst[i] = (unsigned char)pattern[index++];
    if (index == period)
      index = 0;
  }
}

/* ---- TLS handshake and common I/O ---- */

static int ssl_send_all_blocking(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = data;
  size_t sent = 0;
  while (sent < length) {
    int written = SSL_write(ssl, bytes + sent, (int)(length - sent));
    if (written <= 0) {
      int err = SSL_get_error(ssl, written);
      if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ)
        continue;
      return 0;
    }
    sent += (size_t)written;
  }
  return 1;
}

typedef struct {
  SSL *ssl;
  unsigned char buffer[65536];
  size_t start;
  size_t end;
} Reader;

static int reader_fill(Reader *reader) {
  if (reader->start > 0) {
    memmove(reader->buffer, reader->buffer + reader->start, reader->end - reader->start);
    reader->end -= reader->start;
    reader->start = 0;
  }
  if (reader->end == sizeof reader->buffer)
    return 0;
  int received = SSL_read(reader->ssl, reader->buffer + reader->end,
                          (int)(sizeof reader->buffer - reader->end));
  if (received <= 0) {
    int err = SSL_get_error(reader->ssl, received);
    if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ)
      return 0;
    return 0;
  }
  reader->end += (size_t)received;
  return 1;
}

static int reader_read_exact(Reader *reader, unsigned char *out, size_t length) {
  while (reader->end - reader->start < length) {
    if (!reader_fill(reader))
      return 0;
  }
  if (length > 0)
    memcpy(out, reader->buffer + reader->start, length);
  reader->start += length;
  return 1;
}

static int reader_read_head(Reader *reader, unsigned char *out, size_t capacity,
                            size_t *length_out) {
  size_t scanned = 0;
  for (;;) {
    size_t available = reader->end - reader->start;
    size_t begin = scanned >= 3 ? scanned - 3 : 0;
    for (size_t i = begin; i + 4 <= available; i++) {
      if (memcmp(reader->buffer + reader->start + i, "\r\n\r\n", 4) == 0) {
        size_t total = i + 4;
        if (total > capacity)
          return 0;
        memcpy(out, reader->buffer + reader->start, total);
        *length_out = total;
        reader->start += total;
        return 1;
      }
    }
    scanned = available;
    if (!reader_fill(reader))
      return 0;
  }
}

/* ---- HTTP/1.1 serving ---- */

static int h1_send_response(SSL *ssl, const PathSpec *spec) {
  char head[1024];
  int head_len;
  if (spec->tag[0] != '\0' && (spec->total == 4096 || spec->total > 4096 ||
      strncmp(spec->pattern, spec->tag, strlen(spec->tag)) == 0)) {
    head_len = snprintf(head, sizeof head,
      "HTTP/1.1 200 OK\r\nContent-Length: %llu\r\nContent-Type: text/plain\r\n"
      "x-peer-tag: %s%s%s\r\n\r\n",
      (unsigned long long)spec->total, spec->tag,
      spec->is_gate ? "\r\nx-peer-gate: " : "", spec->is_gate ? spec->gate : "");
  } else {
    head_len = snprintf(head, sizeof head,
      "HTTP/1.1 200 OK\r\nContent-Length: %llu\r\nContent-Type: text/plain\r\n\r\n",
      (unsigned long long)spec->total);
  }
  if (head_len <= 0 || (size_t)head_len >= sizeof head ||
      !ssl_send_all_blocking(ssl, head, (size_t)head_len))
    return -1;
  unsigned char chunk[65536];
  uint64_t sent = 0;
  while (sent < spec->total) {
    size_t amount = sizeof chunk;
    if (spec->total - sent < amount)
      amount = (size_t)(spec->total - sent);
    fill_pattern(chunk, amount, spec->pattern, sent);
    if (!ssl_send_all_blocking(ssl, chunk, amount))
      return -1;
    sent += amount;
  }
  return 0;
}

static int parse_content_length(const unsigned char *head, size_t head_len,
                                unsigned long long *content_length) {
  *content_length = 0;
  const char *text = (const char *)head;
  size_t position = 0;
  while (position < head_len) {
    size_t eol = position;
    while (eol + 1 < head_len && !(text[eol] == '\r' && text[eol + 1] == '\n'))
      eol++;
    if (eol == position)
      break;
    size_t line_length = eol - position;
    if (line_length >= 15 && strncasecmp(text + position, "Content-Length:", 15) == 0) {
      char value[64];
      size_t start = position + 15;
      while (start < eol && (text[start] == ' ' || text[start] == '\t'))
        start++;
      size_t count = eol - start;
      if (count >= sizeof value)
        count = sizeof value - 1;
      memcpy(value, text + start, count);
      value[count] = '\0';
      char *end = NULL;
      unsigned long long parsed = strtoull(value, &end, 10);
      if (end != NULL && end != value)
        *content_length = parsed;
    }
    position = eol + 2;
  }
  return 0;
}

static int head_wants_close(const unsigned char *head, size_t head_len) {
  const char *text = (const char *)head;
  size_t position = 0;
  while (position < head_len) {
    size_t eol = position;
    while (eol + 1 < head_len && !(text[eol] == '\r' && text[eol + 1] == '\n'))
      eol++;
    if (eol == position)
      break;
    size_t line_length = eol - position;
    if (line_length >= 11 && strncasecmp(text + position, "Connection:", 11) == 0) {
      size_t start = position + 11;
      while (start < eol && (text[start] == ' ' || text[start] == '\t'))
        start++;
      if (eol - start >= 5 && strncasecmp(text + start, "close", 5) == 0)
        return 1;
    }
    position = eol + 2;
  }
  return 0;
}

static void serve_h1_connection(SSL *ssl, int conn_id) {
  Reader reader;
  memset(&reader, 0, sizeof reader);
  reader.ssl = ssl;
  unsigned char head[65536];
  size_t head_length = 0;
  while (!g_stopping && reader_read_head(&reader, head, sizeof head, &head_length)) {
    char request_line[1024];
    size_t line_end = 0;
    while (line_end + 1 < head_length &&
           !(head[line_end] == '\r' && head[line_end + 1] == '\n'))
      line_end++;
    size_t request_length = line_end < sizeof request_line - 1 ? line_end : sizeof request_line - 1;
    memcpy(request_line, head, request_length);
    request_line[request_length] = '\0';
    out_line("H1_FIRST_LINE %s", request_line);
    char method[32];
    char target[512];
    char version[32];
    target[0] = '\0';
    if (sscanf(request_line, "%31s %511s %31s", method, target, version) < 2)
      break;
    unsigned long long content_length = 0;
    parse_content_length(head, head_length, &content_length);
    int close_after = head_wants_close(head, head_length);
    if (content_length > 0 && content_length <= (32ull * 1024ull * 1024ull)) {
      unsigned char discard[4096];
      unsigned long long remaining = content_length;
      while (remaining > 0) {
        size_t piece = remaining < sizeof discard ? (size_t)remaining : sizeof discard;
        if (!reader_read_exact(&reader, discard, piece))
          return;
        remaining -= piece;
      }
    }
    out_line("REQUEST %d 0 %s", conn_id, target);
    PathSpec spec;
    parse_path(target, &spec);
    if (spec.is_gate) {
      out_line("HELD %s 0", spec.gate);
      if (!wait_gate_blocking(spec.gate))
        break;
      out_line("GATE_OPEN %s 0", spec.gate);
    }
    if (h1_send_response(ssl, &spec) != 0)
      break;
    out_line("RESPONSE %d 0 %s %llu", conn_id, target,
             (unsigned long long)spec.total);
    if (close_after)
      break;
  }
  out_line("CLOSE %d", conn_id);
}

/* ---- HTTP/2 connection state ---- */

typedef struct {
  int active;
  uint32_t id;
  char path[512];
  char tag[160];
  char gate[64];
  char pattern[512];
  int is_gate;
  int ready;
  int headers_sent;
  int end_sent;
  int cancelled;
  uint64_t total;
  uint64_t sent;
  int64_t send_window;
} H2Stream;

typedef struct {
  SSL *ssl;
  int fd;
  int conn_id;
  int wake_r;
  int wake_w;
  unsigned char *in;
  size_t in_len;
  size_t in_off;
  size_t in_cap;
  unsigned char *out;
  size_t out_len;
  size_t out_off;
  size_t out_cap;
  int64_t conn_window;
  int64_t peer_initial_window;
  H2Stream streams[H2_MAX_STREAMS];
  int goaway_mode;
  int first_stream_seen;
  uint32_t first_stream_id;
  int goaway_sent;
  int preface_seen;
  int failed;
  int eof;
  int need_write;
  uint64_t app_bytes;
} H2Conn;

static int out_reserve(H2Conn *conn, size_t extra, unsigned char **dest) {
  if (conn->out_len + extra > conn->out_cap) {
    size_t capacity = conn->out_cap == 0 ? 65536 : conn->out_cap;
    while (capacity < conn->out_len + extra)
      capacity *= 2;
    if (capacity > (8u * 1024u * 1024u))
      return -1;
    unsigned char *grown = realloc(conn->out, capacity);
    if (grown == NULL)
      return -1;
    conn->out = grown;
    conn->out_cap = capacity;
  }
  if (dest != NULL)
    *dest = conn->out + conn->out_len;
  return 0;
}

static int out_append(H2Conn *conn, const void *data, size_t length) {
  if (length == 0)
    return 0;
  unsigned char *dest = NULL;
  if (out_reserve(conn, length, &dest) != 0)
    return -1;
  memcpy(dest, data, length);
  conn->out_len += length;
  return 0;
}

static int queue_frame_header(H2Conn *conn, unsigned type, unsigned flags,
                              uint32_t stream_id, size_t length) {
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
  return out_append(conn, header, sizeof header);
}

static int queue_empty_frame(H2Conn *conn, unsigned type, unsigned flags,
                             uint32_t stream_id, const unsigned char *payload,
                             size_t length) {
  if (queue_frame_header(conn, type, flags, stream_id, length) != 0)
    return -1;
  if (length > 0 && out_append(conn, payload, length) != 0)
    return -1;
  return 0;
}

static int hpack_literal(unsigned char *block, size_t *used, size_t capacity,
                         const char *name, const char *value) {
  size_t name_length = strlen(name);
  size_t value_length = strlen(value);
  if (name_length >= 127 || value_length >= 127)
    return -1;
  if (*used + 3 + name_length + value_length > capacity)
    return -1;
  block[(*used)++] = 0x00; /* literal without indexing, new name */
  block[(*used)++] = (unsigned char)name_length;
  memcpy(block + *used, name, name_length);
  *used += name_length;
  block[(*used)++] = (unsigned char)value_length;
  memcpy(block + *used, value, value_length);
  *used += value_length;
  return 0;
}

static H2Stream *find_stream(H2Conn *conn, uint32_t stream_id) {
  for (int i = 0; i < H2_MAX_STREAMS; i++) {
    if (conn->streams[i].active && conn->streams[i].id == stream_id)
      return &conn->streams[i];
  }
  return NULL;
}

static H2Stream *allocate_stream(H2Conn *conn, uint32_t stream_id) {
  for (int i = 0; i < H2_MAX_STREAMS; i++) {
    if (!conn->streams[i].active) {
      memset(&conn->streams[i], 0, sizeof conn->streams[i]);
      conn->streams[i].active = 1;
      conn->streams[i].id = stream_id;
      conn->streams[i].send_window = conn->peer_initial_window;
      return &conn->streams[i];
    }
  }
  return NULL;
}

static int queue_headers(H2Conn *conn, H2Stream *stream) {
  unsigned char block[512];
  size_t used = 0;
  block[used++] = 0x88; /* :status 200 */
  char length_text[32];
  snprintf(length_text, sizeof length_text, "%llu",
           (unsigned long long)stream->total);
  if (hpack_literal(block, &used, sizeof block, "content-length", length_text) != 0)
    return -1;
  if (stream->tag[0] != '\0' &&
      hpack_literal(block, &used, sizeof block, "x-peer-tag", stream->tag) != 0)
    return -1;
  if (stream->is_gate && stream->gate[0] != '\0' &&
      hpack_literal(block, &used, sizeof block, "x-peer-gate", stream->gate) != 0)
    return -1;
  unsigned flags = FLAG_END_HEADERS;
  if (stream->total == 0)
    flags |= FLAG_END_STREAM;
  if (queue_frame_header(conn, FRAME_HEADERS, flags, stream->id, used) != 0)
    return -1;
  return out_append(conn, block, used);
}

static int queue_data_pattern(H2Conn *conn, H2Stream *stream, size_t amount,
                              int end_stream) {
  if (queue_frame_header(conn, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0,
                         stream->id, amount) != 0)
    return -1;
  unsigned char *dest = NULL;
  if (out_reserve(conn, amount, &dest) != 0)
    return -1;
  fill_pattern(dest, amount, stream->pattern, stream->sent);
  conn->out_len += amount;
  return 0;
}

static void drive_streams(H2Conn *conn) {
  for (int i = 0; i < H2_MAX_STREAMS; i++) {
    H2Stream *stream = &conn->streams[i];
    if (!stream->active || stream->cancelled || stream->ready)
      continue;
    if (stream->is_gate && gate_is_released(stream->gate)) {
      stream->ready = 1;
      out_line("GATE_OPEN %s %u", stream->gate, stream->id);
    }
  }
  for (int i = 0; i < H2_MAX_STREAMS; i++) {
    H2Stream *stream = &conn->streams[i];
    if (!stream->active || stream->cancelled || !stream->ready || stream->headers_sent)
      continue;
    if (queue_headers(conn, stream) != 0) {
      conn->failed = 1;
      return;
    }
    stream->headers_sent = 1;
    if (stream->total == 0) {
      stream->end_sent = 1;
      out_line("RESPONSE %d %u %s 0", conn->conn_id, stream->id, stream->path);
    }
  }
  for (;;) {
    int progress = 0;
    if (conn->out_len - conn->out_off >= H2_OUT_CAP)
      break;
    for (int i = 0; i < H2_MAX_STREAMS; i++) {
      H2Stream *stream = &conn->streams[i];
      if (!stream->active || stream->cancelled || !stream->headers_sent ||
          stream->end_sent || stream->total == 0)
        continue;
      if (conn->out_len - conn->out_off >= H2_OUT_CAP)
        break;
      uint64_t remaining = stream->total - stream->sent;
      if (remaining == 0)
        continue;
      int64_t credit = conn->conn_window < stream->send_window
        ? conn->conn_window : stream->send_window;
      if (credit <= 0)
        continue;
      size_t amount = H2_MAX_FRAME;
      if ((uint64_t)amount > remaining)
        amount = (size_t)remaining;
      if ((int64_t)amount > credit)
        amount = (size_t)credit;
      size_t budget = H2_OUT_CAP - (conn->out_len - conn->out_off);
      if (amount > budget)
        amount = budget;
      if (amount == 0)
        continue;
      int end_stream = stream->sent + amount == stream->total;
      if (queue_data_pattern(conn, stream, amount, end_stream) != 0) {
        conn->failed = 1;
        return;
      }
      stream->sent += amount;
      conn->conn_window -= (int64_t)amount;
      stream->send_window -= (int64_t)amount;
      progress = 1;
      if (end_stream) {
        stream->end_sent = 1;
        out_line("RESPONSE %d %u %s %llu", conn->conn_id, stream->id,
                 stream->path, (unsigned long long)stream->total);
      }
    }
    if (!progress)
      break;
  }
}

static int flush_output(H2Conn *conn) {
  while (conn->out_off < conn->out_len) {
    size_t remaining = conn->out_len - conn->out_off;
    int chunk = remaining > 65536 ? 65536 : (int)remaining;
    int written = SSL_write(conn->ssl, conn->out + conn->out_off, chunk);
    if (written > 0) {
      conn->out_off += (size_t)written;
      conn->need_write = 0;
    } else {
      int err = SSL_get_error(conn->ssl, written);
      if (err == SSL_ERROR_WANT_WRITE) {
        conn->need_write = 1;
        return 0;
      }
      if (err == SSL_ERROR_WANT_READ) {
        conn->need_write = 0;
        return 0;
      }
      return -1;
    }
  }
  conn->out_off = 0;
  conn->out_len = 0;
  return 0;
}

static void read_input(H2Conn *conn) {
  unsigned char buffer[65536];
  for (;;) {
    int received = SSL_read(conn->ssl, buffer, (int)sizeof buffer);
    if (received > 0) {
      if (conn->in_len + (size_t)received > conn->in_cap) {
        size_t capacity = conn->in_cap == 0 ? 65536 : conn->in_cap;
        while (capacity < conn->in_len + (size_t)received)
          capacity *= 2;
        unsigned char *grown = realloc(conn->in, capacity);
        if (grown == NULL) {
          conn->failed = 1;
          return;
        }
        conn->in = grown;
        conn->in_cap = capacity;
      }
      memcpy(conn->in + conn->in_len, buffer, (size_t)received);
      conn->in_len += (size_t)received;
      conn->app_bytes += (uint64_t)received;
      continue;
    }
    int err = SSL_get_error(conn->ssl, received);
    if (err == SSL_ERROR_WANT_READ)
      break;
    if (err == SSL_ERROR_WANT_WRITE) {
      conn->need_write = 1;
      break;
    }
    if (received == 0 || err == SSL_ERROR_ZERO_RETURN) {
      conn->eof = 1;
      break;
    }
    conn->failed = 1;
    break;
  }
}

static int decode_integer(const unsigned char *block, size_t length, size_t *position,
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

static int decode_string(const unsigned char *block, size_t length, size_t *position,
                         const unsigned char **value_out, size_t *value_length_out) {
  if (*position >= length)
    return -1;
  int huffman = (block[*position] & 0x80u) != 0;
  size_t string_length = 0;
  if (decode_integer(block, length, position, 7, &string_length) != 0)
    return -1;
  if (string_length > length - *position)
    return -1;
  *value_out = block + *position;
  *value_length_out = string_length;
  *position += string_length;
  return huffman ? -1 : 0;
}

static int decode_path(const unsigned char *block, size_t length, char *path_out,
                       size_t capacity) {
  size_t position = 0;
  int found = 0;
  while (position < length) {
    unsigned char first = block[position];
    if ((first & 0x80u) != 0) {
      size_t index = 0;
      if (decode_integer(block, length, &position, 7, &index) != 0)
        return -1;
      if (index == 4 && !found) {
        snprintf(path_out, capacity, "/");
        found = 1;
      } else if (index == 5 && !found) {
        snprintf(path_out, capacity, "/index.html");
        found = 1;
      }
    } else if ((first & 0x40u) != 0 || (first & 0x20u) == 0) {
      unsigned prefix = (first & 0x40u) != 0 ? 6 : 4;
      if ((first & 0x20u) != 0 && (first & 0x40u) == 0) {
        size_t table_size = 0;
        if (decode_integer(block, length, &position, 5, &table_size) != 0)
          return -1;
        (void)table_size;
        continue;
      }
      size_t name_index = 0;
      int is_path = 0;
      if (decode_integer(block, length, &position, prefix, &name_index) != 0)
        return -1;
      if (name_index == 0) {
        const unsigned char *name = NULL;
        size_t name_length = 0;
        if (decode_string(block, length, &position, &name, &name_length) != 0)
          return -1;
        is_path = name_length == 5 && memcmp(name, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value = NULL;
      size_t value_length = 0;
      if (decode_string(block, length, &position, &value, &value_length) != 0)
        return -1;
      if (is_path && !found) {
        size_t copy = value_length < capacity - 1 ? value_length : capacity - 1;
        memcpy(path_out, value, copy);
        path_out[copy] = '\0';
        found = 1;
      }
    } else {
      size_t table_size = 0;
      if (decode_integer(block, length, &position, 5, &table_size) != 0)
        return -1;
      (void)table_size;
    }
  }
  return found ? 0 : -1;
}

static void send_goaway(H2Conn *conn, uint32_t last_stream_id, uint32_t code) {
  unsigned char payload[8];
  payload[0] = (unsigned char)((last_stream_id >> 24) & 0x7fu);
  payload[1] = (unsigned char)((last_stream_id >> 16) & 0xffu);
  payload[2] = (unsigned char)((last_stream_id >> 8) & 0xffu);
  payload[3] = (unsigned char)(last_stream_id & 0xffu);
  payload[4] = (unsigned char)((code >> 24) & 0xffu);
  payload[5] = (unsigned char)((code >> 16) & 0xffu);
  payload[6] = (unsigned char)((code >> 8) & 0xffu);
  payload[7] = (unsigned char)(code & 0xffu);
  if (queue_empty_frame(conn, FRAME_GOAWAY, 0, 0, payload, sizeof payload) != 0)
    conn->failed = 1;
}

static void process_frame(H2Conn *conn, unsigned type, unsigned flags,
                          uint32_t stream_id, const unsigned char *payload,
                          size_t length) {
  if (type == FRAME_SETTINGS) {
    if ((flags & FLAG_ACK) == 0) {
      for (size_t pos = 0; pos + 6 <= length; pos += 6) {
        uint16_t id = (uint16_t)((payload[pos] << 8) | payload[pos + 1]);
        uint32_t value = ((uint32_t)payload[pos + 2] << 24) |
                         ((uint32_t)payload[pos + 3] << 16) |
                         ((uint32_t)payload[pos + 4] << 8) |
                         (uint32_t)payload[pos + 5];
        if (id == 4) {
          int64_t next = (int64_t)value;
          int64_t delta = next - conn->peer_initial_window;
          conn->peer_initial_window = next;
          for (int i = 0; i < H2_MAX_STREAMS; i++) {
            if (conn->streams[i].active)
              conn->streams[i].send_window += delta;
          }
        }
      }
      unsigned char empty = 0;
      if (queue_empty_frame(conn, FRAME_SETTINGS, FLAG_ACK, 0, &empty, 0) != 0)
        conn->failed = 1;
    }
    return;
  }
  if (type == FRAME_PING) {
    if ((flags & FLAG_ACK) == 0 && length == 8) {
      if (queue_empty_frame(conn, FRAME_PING, FLAG_ACK, 0, payload, 8) != 0)
        conn->failed = 1;
    }
    return;
  }
  if (type == FRAME_WINDOW_UPDATE) {
    if (length >= 4) {
      uint32_t increment = (((uint32_t)payload[0] & 0x7fu) << 24) |
                           ((uint32_t)payload[1] << 16) |
                           ((uint32_t)payload[2] << 8) |
                           (uint32_t)payload[3];
      if (stream_id == 0) {
        conn->conn_window += (int64_t)increment;
      } else {
        H2Stream *stream = find_stream(conn, stream_id);
        if (stream != NULL)
          stream->send_window += (int64_t)increment;
      }
    }
    return;
  }
  if (type == FRAME_RST_STREAM) {
    uint32_t code = 0;
    if (length >= 4) {
      code = ((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
             ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
    }
    out_line("CLIENT_RST %u %u", stream_id, code);
    H2Stream *stream = find_stream(conn, stream_id);
    if (stream != NULL && !stream->end_sent) {
      stream->cancelled = 1;
      stream->end_sent = 1;
    }
    return;
  }
  if (type == FRAME_HEADERS) {
    if (stream_id == 0 || (stream_id & 1u) == 0) {
      fail_line("connection %d request HEADERS named even or zero stream %u",
                conn->conn_id, stream_id);
      conn->failed = 1;
      return;
    }
    if ((flags & FLAG_END_HEADERS) == 0) {
      fail_line("connection %d request HEADERS carried CONTINUATION", conn->conn_id);
      conn->failed = 1;
      return;
    }
    char path[512];
    if (decode_path(payload, length, path, sizeof path) != 0) {
      fail_line("connection %d could not decode :path on stream %u",
                conn->conn_id, stream_id);
      conn->failed = 1;
      return;
    }
    out_line("REQUEST %d %u %s", conn->conn_id, stream_id, path);
    if (conn->goaway_mode && conn->conn_id == 0) {
      if (!conn->first_stream_seen) {
        conn->first_stream_seen = 1;
        conn->first_stream_id = stream_id;
      } else {
        if (!conn->goaway_sent) {
          conn->goaway_sent = 1;
          send_goaway(conn, conn->first_stream_id, 11);
          out_line("GOAWAY_SENT %u 11", conn->first_stream_id);
          out_line("UNPROCESSED %u", stream_id);
        } else {
          out_line("UNEXPECTED_HEADERS %u", stream_id);
          conn->failed = 1;
        }
        return;
      }
    }
    PathSpec spec;
    parse_path(path, &spec);
    if (spec.is_reset) {
      unsigned char reset[4] = {0, 0, 0, 7};
      if (queue_empty_frame(conn, FRAME_RST_STREAM, 0, stream_id, reset, 4) != 0) {
        conn->failed = 1;
        return;
      }
      out_line("RST_SENT %u 7", stream_id);
      return;
    }
    H2Stream *stream = allocate_stream(conn, stream_id);
    if (stream == NULL) {
      fail_line("connection %d exhausted stream table on stream %u",
                conn->conn_id, stream_id);
      conn->failed = 1;
      return;
    }
    snprintf(stream->path, sizeof stream->path, "%s", path);
    snprintf(stream->tag, sizeof stream->tag, "%s", spec.tag);
    snprintf(stream->gate, sizeof stream->gate, "%s", spec.gate);
    snprintf(stream->pattern, sizeof stream->pattern, "%s", spec.pattern);
    stream->is_gate = spec.is_gate;
    stream->total = spec.total;
    stream->ready = !spec.is_gate;
    if (stream->is_gate) {
      out_line("HELD %s %u", stream->gate, stream->id);
    }
    return;
  }
  if (type == FRAME_DATA) {
    /* Request bodies are drained; no test in the embedding matrix uploads a body. */
    return;
  }
  if (type == FRAME_GOAWAY) {
    return;
  }
}

static void parse_input(H2Conn *conn) {
  while (!conn->failed) {
    size_t available = conn->in_len - conn->in_off;
    if (!conn->preface_seen) {
      if (available < sizeof client_preface)
        break;
      if (memcmp(conn->in + conn->in_off, client_preface, sizeof client_preface) != 0) {
        fail_line("connection %d first 24 decrypted bytes are not the HTTP/2 preface",
                  conn->conn_id);
        conn->failed = 1;
        break;
      }
      conn->in_off += sizeof client_preface;
      conn->preface_seen = 1;
      out_line("PREFACE");
      continue;
    }
    if (available < 9)
      break;
    const unsigned char *header = conn->in + conn->in_off;
    size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream_id = (((uint32_t)header[5] & 0x7fu) << 24) |
                         ((uint32_t)header[6] << 16) |
                         ((uint32_t)header[7] << 8) |
                         (uint32_t)header[8];
    if (length > (1u << 20)) {
      fail_line("connection %d received oversized frame %zu", conn->conn_id, length);
      conn->failed = 1;
      break;
    }
    if (available < 9 + length)
      break;
    if (type == FRAME_HEADERS) {
      unsigned char *block = malloc(length == 0 ? 1 : length);
      if (block == NULL) {
        conn->failed = 1;
        break;
      }
      memcpy(block, header + 9, length);
      /* process_frame expects a mutable copy only for read; decode_path is const. */
      process_frame(conn, type, flags, stream_id, block, length);
      free(block);
    } else {
      process_frame(conn, type, flags, stream_id, header + 9, length);
    }
    conn->in_off += 9 + length;
  }
  if (conn->in_off > 0) {
    if (conn->in_off < conn->in_len) {
      memmove(conn->in, conn->in + conn->in_off, conn->in_len - conn->in_off);
      conn->in_len -= conn->in_off;
    } else {
      conn->in_len = 0;
    }
    conn->in_off = 0;
  }
}

static void drain_wake_pipe(int fd) {
  char buffer[64];
  for (;;) {
    ssize_t got = read(fd, buffer, sizeof buffer);
    if (got <= 0)
      break;
  }
}

static void serve_h2_connection(SSL *ssl, int fd, int conn_id, const char *mode) {
  H2Conn conn;
  memset(&conn, 0, sizeof conn);
  conn.ssl = ssl;
  conn.fd = fd;
  conn.conn_id = conn_id;
  conn.conn_window = 65535;
  conn.peer_initial_window = 65535;
  conn.goaway_mode = strcmp(mode, "h2-goaway") == 0;
  int wake[2];
  if (pipe(wake) != 0) {
    fail_line("connection %d pipe failed", conn_id);
    return;
  }
  int flags = fcntl(wake[0], F_GETFL, 0);
  if (flags >= 0)
    fcntl(wake[0], F_SETFL, flags | O_NONBLOCK);
  flags = fcntl(wake[1], F_GETFL, 0);
  if (flags >= 0)
    fcntl(wake[1], F_SETFL, flags | O_NONBLOCK);
  conn.wake_r = wake[0];
  conn.wake_w = wake[1];
  wake_register(conn.wake_w);
  flags = fcntl(fd, F_GETFL, 0);
  if (flags >= 0)
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  /* Server initial SETTINGS is first on the wire. */
  if (queue_empty_frame(&conn, FRAME_SETTINGS, 0, 0, NULL, 0) != 0)
    conn.failed = 1;
  while (!g_stopping && !conn.failed && !(conn.eof && conn.out_off == conn.out_len)) {
    if (SSL_pending(ssl) > 0) {
      read_input(&conn);
      parse_input(&conn);
      if (conn.failed)
        break;
    }
    if (flush_output(&conn) != 0) {
      conn.failed = 1;
      break;
    }
    drive_streams(&conn);
    if (flush_output(&conn) != 0) {
      conn.failed = 1;
      break;
    }
    if (conn.failed)
      break;
    if (conn.eof && conn.out_off == conn.out_len)
      break;
    struct pollfd watched[2];
    watched[0].fd = fd;
    watched[0].events = POLLIN;
    if (conn.out_off < conn.out_len || conn.need_write)
      watched[0].events |= POLLOUT;
    watched[0].revents = 0;
    watched[1].fd = conn.wake_r;
    watched[1].events = POLLIN;
    watched[1].revents = 0;
    int ready = poll(watched, 2, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      conn.failed = 1;
      break;
    }
    if ((watched[1].revents & POLLIN) != 0)
      drain_wake_pipe(conn.wake_r);
    if ((watched[0].revents & (POLLIN | POLLOUT | POLLHUP | POLLERR)) != 0) {
      if ((watched[0].revents & (POLLIN | POLLHUP | POLLERR)) != 0)
        read_input(&conn);
      parse_input(&conn);
    }
  }
  if (flush_output(&conn) == 0) {
    /* best-effort flush of any final frames */
  }
  wake_unregister(conn.wake_w);
  close(conn.wake_r);
  close(conn.wake_w);
  free(conn.in);
  free(conn.out);
  out_line("APPBYTES %llu", (unsigned long long)conn.app_bytes);
  out_line("CLOSE %d", conn_id);
}

/* ---- Per-connection thread ---- */

#define MODE_COUNT 4

typedef struct {
  SSL_CTX *ctx;
  int fd;
  int conn_id;
  char mode[32];
} ConnArg;

static int mode_is_h2(const char *mode) {
  return strcmp(mode, "h2") == 0 || strcmp(mode, "h2-goaway") == 0;
}

static void *connection_thread(void *argument) {
  ConnArg *arg = (ConnArg *)argument;
  SSL_CTX *ctx = arg->ctx;
  int fd = arg->fd;
  int conn_id = arg->conn_id;
  char mode[32];
  snprintf(mode, sizeof mode, "%s", arg->mode);
  free(arg);
  AlpnObs obs;
  memset(&obs, 0, sizeof obs);
  snprintf(obs.selected, sizeof obs.selected, "none");
  SSL *ssl = SSL_new(ctx);
  if (ssl == NULL) {
    fail_line("connection %d SSL_new failed", conn_id);
    out_line("HANDSHAKE failed");
    out_line("APPBYTES 0");
    out_line("NO_PREFACE");
    out_line("NO_REQUEST");
    out_line("CLOSE %d", conn_id);
    close(fd);
    return NULL;
  }
  SSL_set_fd(ssl, fd);
  SSL_set_ex_data(ssl, alpn_ex_index, &obs);
  int ok = SSL_accept(ssl) == 1;
  out_line("ALPN OFFERED %s", obs.offered[0] == '\0' ? "-" : obs.offered);
  out_line("ALPN SELECTED %s", obs.selected[0] == '\0' ? "none" : obs.selected);
  out_line("HANDSHAKE %s", ok ? "ok" : "failed");
  if (!ok) {
    unsigned long error = ERR_get_error();
    char text[256];
    ERR_error_string_n(error, text, sizeof text);
    fail_line("connection %d TLS handshake failed: %s", conn_id, text);
    ERR_clear_error();
    out_line("APPBYTES 0");
    out_line("NO_PREFACE");
    out_line("NO_REQUEST");
    out_line("CLOSE %d", conn_id);
    SSL_free(ssl);
    close(fd);
    return NULL;
  }
  if (mode_is_h2(mode)) {
    if (strcmp(obs.selected, "h2") != 0) {
      fail_line("connection %d selected ALPN %s, expected h2", conn_id, obs.selected);
      out_line("UNEXPECTED_ALPN %s", obs.selected);
      out_line("CLOSE %d", conn_id);
      SSL_free(ssl);
      close(fd);
      return NULL;
    }
    serve_h2_connection(ssl, fd, conn_id, mode);
  } else {
    if (obs.selected[0] != '\0' && strcmp(obs.selected, "http/1.1") != 0) {
      fail_line("connection %d selected ALPN %s, expected http/1.1", conn_id, obs.selected);
      out_line("CLOSE %d", conn_id);
      SSL_free(ssl);
      close(fd);
      return NULL;
    }
    serve_h1_connection(ssl, conn_id);
  }
  SSL_shutdown(ssl);
  SSL_free(ssl);
  close(fd);
  return NULL;
}

/* ---- Accept loop and stdin control ---- */

static int accept_or_stop(int listener, int *accepted_count) {
  for (;;) {
    if (g_stopping)
      return -1;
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
      perror("async-embed-peer: poll");
      return -2;
    }
    if ((fds[1].revents & POLLIN) != 0) {
      int fd = accept(listener, NULL, NULL);
      if (fd < 0) {
        if (errno == EINTR)
          continue;
        perror("async-embed-peer: accept");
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
      if (strcmp(line, "STOP") == 0)
        return -1;
      if (strcmp(line, "COUNT") == 0) {
        out_line("ACCEPT_COUNT %d", accepted_count != NULL ? *accepted_count : 0);
        continue;
      }
      if (strncmp(line, "RELEASE ", 8) == 0) {
        gate_release(line + 8);
        continue;
      }
    }
  }
}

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
  g_mode = mode;
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select_cb, NULL);
  return ctx;
}

int main(int argc, char **argv) {
  const char *mode = NULL;
  const char *cert = NULL;
  const char *key = NULL;
  for (int index = 1; index < argc; index++) {
    if (strcmp(argv[index], "--cert") == 0 && index + 1 < argc)
      cert = argv[++index];
    else if (strcmp(argv[index], "--key") == 0 && index + 1 < argc)
      key = argv[++index];
    else if (strcmp(argv[index], "--mode") == 0 && index + 1 < argc)
      mode = argv[++index];
    else if (mode == NULL)
      mode = argv[index];
    else {
      fail_line("unexpected argument %s", argv[index]);
      return 2;
    }
  }
  if (mode == NULL || cert == NULL || key == NULL) {
    fail_line("usage: async-embed-peer <h2|h2-goaway|h1|h1-only> --cert <pem> --key <pem>");
    return 2;
  }
  if (strcmp(mode, "h2") != 0 && strcmp(mode, "h2-goaway") != 0 &&
      strcmp(mode, "h1") != 0 && strcmp(mode, "h1-only") != 0) {
    fail_line("unknown mode %s", mode);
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
    perror("async-embed-peer: socket");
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
    perror("async-embed-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 64) != 0) {
    perror("async-embed-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("async-embed-peer: getsockname");
    close(listener);
    return 1;
  }
  out_line("PORT %u", (unsigned)ntohs(address.sin_port));
  out_line("LISTENING");
  SSL_CTX *ctx = make_tls_context(cert, key, mode);
  if (ctx == NULL) {
    close(listener);
    return 1;
  }
  int accepted_count = 0;
  int result = 0;
  for (;;) {
    int fd = accept_or_stop(listener, &accepted_count);
    if (fd == -1) {
      break;
    }
    if (fd < 0) {
      result = 1;
      break;
    }
    int conn_id = accepted_count;
    accepted_count++;
    out_line("ACCEPT %d", conn_id);
    ConnArg *arg = malloc(sizeof *arg);
    if (arg == NULL) {
      close(fd);
      result = 1;
      break;
    }
    arg->ctx = ctx;
    arg->fd = fd;
    arg->conn_id = conn_id;
    snprintf(arg->mode, sizeof arg->mode, "%s", mode);
    pthread_t thread;
    if (pthread_create(&thread, NULL, connection_thread, arg) != 0) {
      free(arg);
      close(fd);
      result = 1;
      break;
    }
    pthread_detach(thread);
  }
  g_stopping = 1;
  pthread_mutex_lock(&gate_lock);
  pthread_cond_broadcast(&gate_cond);
  pthread_mutex_unlock(&gate_lock);
  wake_all_connections();
  close(listener);
  SSL_CTX_free(ctx);
  if (result == 0)
    out_line("DONE");
  return result == 0 ? 0 : 1;
}
