/*
  A strict OpenSSL loopback peer for the HTTPS HTTP/2 streaming bodySource contract.

  Usage: https-h2-streaming-peer <mode> --cert <pem> --key <pem>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, prints `LISTENING` once the
  listener is ready, accepts loopback connections, selects ALPN `h2`, and serves the scripted
  exchange for its mode. It reaches no interface other than loopback and reads no clock.

  Stdin controls:
    STOP                stop accepting and exit after live connections close
    COUNT               print `ACCEPT_COUNT <n>`
    RELEASE <name>      open the named deterministic gate (`RELEASE ALL` opens every gate)

  Observation lines:
    ACCEPT <conn>
    ALPN SELECTED <protocol>
    REQUEST <conn> <stream> <path>
    REQUEST_DATA <conn> <stream> <bytes> <end_stream>
    REQUEST_BODY_OK <conn> <stream> <path> <bytes>
    REQUEST_END <conn> <stream> <path> <bytes>
    FIRST_PIECE <stream> <bytes>
    RESPONSE_HEAD <stream> <status> <end_stream>
    RESPONSE_DATA <stream> <bytes> <end_stream>
    RESPONSE_TRAILERS <stream> <count>
    EARLY_RESPONSE_SENT <stream> <request_bytes_seen>
    WINDOW_UPDATE client|server <stream> <increment>
    STREAM_UPDATE_BEFORE_POP <stream> <count>
    STREAM_UPDATE_OK <stream> <increment>
    RST_CLIENT <stream> <code>
    RST_SERVER <stream> <code>
    CLIENT_DATA_AFTER_RST <stream> <count>
    KEYUPDATE_SENT <stream>
    CLOSE <conn>
    DONE (on exit 0)

  Modes:
    bidi-early-response        two gated POST streams `/bidi-a` and `/bidi-b`; `/bidi-a` receives
                               response HEADERS and DATA `early-a` before any request body DATA,
                               grants request credit as DATA arrives, validates both exact request
                               bodies and END_STREAM, then sends `/bidi-a` trailers/END and the
                               `/bidi-b` response.
    nonretaining-credit        `/credit-a` POST plus `/credit-sibling` GET plus `/credit-reuse`
                               GET on one connection; sends `/credit-a` HEADERS + exact unpadded
                               4096-octet DATA without END_STREAM, observes the connection-level
                               `WINDOW_UPDATE 0 4096` immediately and zero stream-level updates for
                               `/credit-a` before consumption (`STREAM_UPDATE_BEFORE_POP`), serves
                               the sibling, then observes exactly one stream `WINDOW_UPDATE` with
                               increment 4096 and sends trailers/END.
    headers-only               `/headers-only` POST with a gated body; validates the exact request
                               body and END_STREAM, then answers one HEADERS block carrying
                               `END_HEADERS|END_STREAM` with status 200 and headers only.
    cancel-gated-body          `/cancel-source` POST with a first request DATA piece then a RST;
                               observes exactly one client RST_STREAM CANCEL (code 8) on the source
                               stream, none on the sibling `/cancel-sibling`, serves the sibling,
                               and reports `CLIENT_DATA_AFTER_RST` count.
    deadline-gated-body        the same script for `/deadline-source` and `/deadline-sibling`.
    interleaved-burst          `/burst-a` POST with 8 gated 2048-octet pieces and `/burst-b` GET;
                               sends response HEADERS, then one `/burst-a` DATA burst (1024 octets)
                               and one `/burst-b` DATA burst (512 octets) after each request DATA
                               piece, validates the exact request body/END_STREAM, and sends both
                               trailer/END_STREAM completions.
    interleaved-burst-keyupdate same script, with a server TLS 1.3 KeyUpdate request emitted on
                               the first `/burst-a` response HEADERS write and reported as
                               `KEYUPDATE_SENT`.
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
#define FLAG_PADDED 0x8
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
  fprintf(stderr, "https-h2-streaming-peer: ");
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

int gate_is_released_locked(const char *name) {
  if (gate_all_released)
    return 1;
  for (int index = 0; index < gate_name_count; index++)
    if (strcmp(gate_names[index], name) == 0)
      return 1;
  return 0;
}

void gate_release(const char *name) {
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
int gate_wait_fd(int fd, const char *name) {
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
    int ready = poll(&watched, 1, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      return 0;
    }
    if ((watched.revents & (POLLHUP | POLLRDHUP | POLLERR | POLLNVAL)) != 0)
      return 0;
    /* Any readable data or control line wakes the wait and loops to re-check the gate. */
  }
}

/* ---- Accept loop with stdin controls ---- */

static pthread_mutex_t accept_count_lock = PTHREAD_MUTEX_INITIALIZER;
static int accepted_total = 0;

static int accept_or_stop(int listener) {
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
      perror("https-h2-streaming-peer: poll");
      return -2;
    }
    if ((fds[1].revents & POLLIN) != 0) {
      int fd = accept(listener, NULL, NULL);
      if (fd < 0) {
        if (errno == EINTR)
          continue;
        perror("https-h2-streaming-peer: accept");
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
      if (strncmp(line, "STOP", 4) == 0)
        return -1;
      if (strncmp(line, "COUNT", 5) == 0) {
        pthread_mutex_lock(&accept_count_lock);
        int count = accepted_total;
        pthread_mutex_unlock(&accept_count_lock);
        out_line("ACCEPT_COUNT %d\n", count);
        continue;
      }
      if (strncmp(line, "RELEASE ", 8) == 0) {
        gate_release(line + 8);
        continue;
      }
    }
  }
}

/* ---- Socket and TLS transport ---- */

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
  return ssl_send_all(conn->ssl, bytes, length);
}

/* Read up to `capacity` decrypted octets. Returns 1 with `*received > 0`, or 0 at end or
 * transport failure. */
static int conn_recv_some(Conn *conn, unsigned char *buffer, size_t capacity, size_t *received) {
  for (;;) {
    int got = SSL_read(conn->ssl, buffer, capacity > 16384 ? 16384 : (int)capacity);
    if (got > 0) {
      conn->app_bytes += got;
      *received = (size_t)got;
      return 1;
    }
    int error = SSL_get_error(conn->ssl, got);
    if (error == SSL_ERROR_SYSCALL && errno == EINTR)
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

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  (void)arg;
  AlpnObs *obs = (AlpnObs *)SSL_get_ex_data(ssl, alpn_ex_index);
  record_offered(obs, in, inlen);
  if (!offered_has(in, inlen, "h2")) {
    if (obs != NULL)
      snprintf(obs->selected, sizeof obs->selected, "none");
    return SSL_TLSEXT_ERR_NOACK;
  }
  if (obs != NULL)
    snprintf(obs->selected, sizeof obs->selected, "h2");
  *out = (const unsigned char *)"h2";
  *outlen = 2;
  return SSL_TLSEXT_ERR_OK;
}

/* Perform the TLS handshake, printing ACCEPT, ALPN OFFERED and ALPN SELECTED, and requiring the
 * negotiated ALPN to be `h2`. */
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
  if (!ok) {
    unsigned long error = ERR_get_error();
    char text[256];
    ERR_error_string_n(error, text, sizeof text);
    fail_line("connection %d TLS handshake failed: %s", conn_id, text);
    ERR_clear_error();
    return 0;
  }
  if (strcmp(obs->selected, "h2") != 0) {
    fail_line("connection %d selected ALPN %s, expected h2", conn_id, obs->selected);
    return 0;
  }
  return 1;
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

/* ---- HTTP/2 exchange helpers ---- */

typedef struct {
  const char *name;
  const char *value;
} Field;

static int send_server_settings(Conn *conn) {
  unsigned char frame[16];
  size_t used = 0;
  if (append_frame(frame, &used, FRAME_SETTINGS, 0, 0, NULL, 0) != 0)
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

static int send_window_update(Conn *conn, uint32_t stream_id, uint32_t increment, int log_server) {
  unsigned char payload[4];
  payload[0] = (unsigned char)((increment >> 24) & 0x7fu);
  payload[1] = (unsigned char)((increment >> 16) & 0xffu);
  payload[2] = (unsigned char)((increment >> 8) & 0xffu);
  payload[3] = (unsigned char)(increment & 0xffu);
  if (send_empty_frame(conn, FRAME_WINDOW_UPDATE, 0, stream_id, payload, 4) != 0)
    return -1;
  if (log_server)
    out_line("WINDOW_UPDATE server %u %u\n", stream_id, increment);
  return 0;
}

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
  out[(*used)++] = 0x00;
  if (append_hpack_string(out, used, capacity, name) != 0)
    return -1;
  if (append_hpack_string(out, used, capacity, value) != 0)
    return -1;
  return 0;
}

static int send_fields(Conn *conn, uint32_t stream_id, const Field *fields, size_t count,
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

/* Answer a SETTINGS or PING frame when one arrives; returns 1 when the frame type was handled
 * here (including an ignored ACK). */
static int answer_generic_control(Conn *conn, const unsigned char header[9],
                                  const unsigned char *payload, size_t length) {
  unsigned type = header[3];
  if (type == FRAME_SETTINGS) {
    if ((header[4] & FLAG_ACK) == 0) {
      if (send_empty_frame(conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0) != 0)
        return -1;
    }
    return 1;
  }
  if (type == FRAME_PING) {
    if ((header[4] & FLAG_ACK) == 0 && length == 8) {
      if (send_empty_frame(conn, FRAME_PING, FLAG_ACK, 0, payload, 8) != 0)
        return -1;
    }
    return 1;
  }
  return 0;
}

/* Read the client preface and its initial SETTINGS; sends the server SETTINGS and ACK. */
static int read_preface_and_settings(Conn *conn) {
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
    free(payload);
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
  if (send_empty_frame(conn, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0) != 0) {
    fail_line("connection %d sending the SETTINGS ACK failed", conn->conn_id);
    return -1;
  }
  return 0;
}

/* Read a HEADERS block including CONTINUATION frames. Takes ownership of `payload`; the returned
 * `*block_out` must be freed by the caller. */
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
  if (length > capacity) {
    free(block);
    free(payload);
    return -1;
  }
  memcpy(block, payload, length);
  size_t used = length;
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

/* ---- Request tracking ---- */

typedef struct {
  int used;
  uint32_t id;
  char path[256];
  unsigned char *body;
  size_t body_len;
  size_t body_cap;
  int saw_headers;
  int request_end;
  int rst_by_client;
  uint32_t rst_code;
  int rst_count;
  int data_after_rst;
} ReqStream;

#define MAX_STREAMS 16

typedef struct {
  ReqStream items[MAX_STREAMS];
  int count;
} ReqTable;

static ReqStream *req_by_id(ReqTable *table, uint32_t id, int create) {
  for (int index = 0; index < table->count; index++)
    if (table->items[index].used && table->items[index].id == id)
      return &table->items[index];
  if (!create || table->count >= MAX_STREAMS)
    return NULL;
  ReqStream *req = &table->items[table->count++];
  memset(req, 0, sizeof *req);
  req->used = 1;
  req->id = id;
  return req;
}

static int req_append(ReqStream *req, const unsigned char *bytes, size_t length) {
  if (length == 0)
    return 0;
  if (req->body_len + length > req->body_cap) {
    size_t next = req->body_cap == 0 ? 4096 : req->body_cap;
    while (next < req->body_len + length)
      next *= 2;
    unsigned char *grown = realloc(req->body, next);
    if (grown == NULL)
      return -1;
    req->body = grown;
    req->body_cap = next;
  }
  memcpy(req->body + req->body_len, bytes, length);
  req->body_len += length;
  return 0;
}

static int req_body_equals(const ReqStream *req, const unsigned char *expected, size_t expected_len) {
  if (req->body_len != expected_len)
    return 0;
  if (expected_len == 0)
    return 1;
  return memcmp(req->body, expected, expected_len) == 0;
}

static void emit_data_after_rst(const ReqTable *table) {
  for (int index = 0; index < table->count; index++) {
    const ReqStream *req = &table->items[index];
    if (req->used && req->rst_by_client)
      out_line("CLIENT_DATA_AFTER_RST %u %d\n", req->id, req->data_after_rst);
  }
}

static int parse_window_update(Conn *conn, const unsigned char header[9],
                               const unsigned char *payload, size_t length,
                               uint32_t *stream_id_out, uint32_t *increment_out) {
  (void)conn;
  if (length != 4) {
    fail_line("WINDOW_UPDATE carried %zu octets, expected 4", length);
    return -1;
  }
  uint32_t stream_id = frame_stream_id(header);
  uint32_t increment = ((uint32_t)(payload[0] & 0x7fu) << 24) | ((uint32_t)payload[1] << 16) |
                       ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
  out_line("WINDOW_UPDATE client %u %u\n", stream_id, increment);
  *stream_id_out = stream_id;
  *increment_out = increment;
  return 0;
}

static int parse_client_rst(Conn *conn, ReqTable *table, const unsigned char header[9],
                            const unsigned char *payload, size_t length, uint32_t *stream_id_out,
                            uint32_t *code_out) {
  (void)conn;
  uint32_t stream_id = frame_stream_id(header);
  if (length != 4) {
    fail_line("RST_STREAM on stream %u carried %zu octets, expected 4", stream_id, length);
    return -1;
  }
  uint32_t code = ((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                  ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
  out_line("RST_CLIENT %u %u\n", stream_id, code);
  ReqStream *req = req_by_id(table, stream_id, 1);
  if (req != NULL) {
    if (req->rst_by_client) {
      req->rst_count++;
    } else {
      req->rst_by_client = 1;
      req->rst_code = code;
      req->rst_count = 1;
    }
  }
  *stream_id_out = stream_id;
  *code_out = code;
  return 0;
}

/* ---- Fixed response header/trailer scripts ---- */

static const Field bidi_a_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "bidi-a"}
};
static const Field bidi_a_trailers[] = {
  {"x-checksum", "bidi-a-sum"},
  {"x-tail", "done-a"}
};
static const Field bidi_b_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "bidi-b"}
};
static const Field bidi_b_trailers[] = {
  {"x-checksum", "bidi-b-sum"},
  {"x-tail", "done-b"}
};
static const Field credit_a_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "credit-a"}
};
static const Field credit_a_trailers[] = {
  {"x-checksum", "credit-sum"},
  {"x-tail", "done"}
};
static const Field credit_sibling_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "credit-sibling"}
};
static const Field credit_reuse_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "credit-reuse"}
};
static const Field headers_only_headers[] = {
  {"content-type", "text/plain"},
  {"x-only", "yes"}
};
static const Field sibling_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "sibling"}
};
static const Field burst_a_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "burst-a"}
};
static const Field burst_a_trailers[] = {
  {"x-checksum", "burst-a-sum"},
  {"x-tail", "done-a"}
};
static const Field burst_b_headers[] = {
  {"content-type", "text/plain"},
  {"x-stream-id", "burst-b"}
};
static const Field burst_b_trailers[] = {
  {"x-checksum", "burst-b-sum"},
  {"x-tail", "done-b"}
};

/* Populate one stream's request DATA (padding stripped). Returns 1 when the stream was already
 * reset by the client (the frame is recorded as post-reset DATA), 0 otherwise, -1 on error. */
static int receive_request_data(Conn *conn, ReqTable *table, const unsigned char header[9],
                                const unsigned char *payload, size_t length, int *end_stream_out) {
  uint32_t stream_id = frame_stream_id(header);
  const unsigned char *data = payload;
  size_t data_length = length;
  if ((header[4] & FLAG_PADDED) != 0) {
    if (length < 1) {
      fail_line("padded DATA on stream %u carried no pad length", stream_id);
      return -1;
    }
    size_t pad = payload[0];
    if (pad + 1 > length) {
      fail_line("padded DATA on stream %u named a pad length beyond its payload", stream_id);
      return -1;
    }
    data = payload + 1;
    data_length = length - 1 - pad;
  }
  ReqStream *req = req_by_id(table, stream_id, 1);
  if (req == NULL) {
    fail_line("too many streams to track");
    return -1;
  }
  int after_reset = 0;
  if (req->rst_by_client) {
    req->data_after_rst++;
    after_reset = 1;
  } else {
    if (req_append(req, data, data_length) != 0) {
      fail_line("allocating the request body of stream %u failed", stream_id);
      return -1;
    }
  }
  int end_stream = (header[4] & FLAG_END_STREAM) != 0;
  out_line("REQUEST_DATA %d %u %zu %d\n", conn->conn_id, stream_id, data_length, end_stream);
  if (end_stream && !after_reset)
    req->request_end = 1;
  if (end_stream_out != NULL)
    *end_stream_out = end_stream;
  return after_reset;
}

/* ---- Mode: bidi-early-response ---- */

static int serve_bidi_early_response_body(Conn *conn) {
  ReqTable table;
  memset(&table, 0, sizeof table);
  int result = 0;
  uint32_t a_id = 0;
  uint32_t b_id = 0;
  int early_sent = 0;
  int a_body_ok = 0;
  int b_body_ok = 0;
  unsigned char *expected_a = malloc(80000);
  if (expected_a == NULL)
    return -1;
  memset(expected_a, 'A', 20000);
  memset(expected_a + 20000, 'B', 30000);
  memset(expected_a + 50000, 'C', 30000);
  static const unsigned char expected_b[] = "bidi-b-request";
  static const unsigned char early_body[] = "early-a";
  static const unsigned char b_response[] = "bidi-b-response";
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        result = -1;
        break;
      }
      payload = NULL;
      char path[256];
      uint32_t stream_id = frame_stream_id(header);
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn->conn_id,
                  stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      ReqStream *req = req_by_id(&table, stream_id, 1);
      if (req == NULL) {
        fail_line("too many streams to track");
        result = -1;
        break;
      }
      req->saw_headers = 1;
      snprintf(req->path, sizeof req->path, "%s", path);
      if ((header[4] & FLAG_END_STREAM) != 0)
        req->request_end = 1;
      out_line("REQUEST %d %u %s\n", conn->conn_id, stream_id, path);
      if (strcmp(path, "/bidi-a") == 0) {
        a_id = stream_id;
        if (send_fields(conn, stream_id, bidi_a_headers,
                        sizeof bidi_a_headers / sizeof bidi_a_headers[0], 1, 0) != 0 ||
            send_data(conn, stream_id, early_body, sizeof early_body - 1, 0) != 0) {
          fail_line("connection %d sending the /bidi-a early response failed", conn->conn_id);
          result = -1;
          break;
        }
        out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
        out_line("RESPONSE_DATA %u %zu 0\n", stream_id, sizeof early_body - 1);
        out_line("EARLY_RESPONSE_SENT %u %zu\n", stream_id, req->body_len);
        early_sent = 1;
      } else if (strcmp(path, "/bidi-b") == 0) {
        b_id = stream_id;
      } else {
        fail_line("connection %d saw unexpected request path %s", conn->conn_id, path);
        result = -1;
      }
      continue;
    }
    if (type == FRAME_DATA) {
      int end_stream = 0;
      int after_reset = receive_request_data(conn, &table, header, payload, length, &end_stream);
      if (after_reset < 0) {
        free(payload);
        result = -1;
        break;
      }
      uint32_t stream_id = frame_stream_id(header);
      if (length > 0) {
        if (send_window_update(conn, 0, (uint32_t)length, 1) != 0 ||
            send_window_update(conn, stream_id, (uint32_t)length, 1) != 0) {
          fail_line("connection %d granting request credit failed", conn->conn_id);
          free(payload);
          result = -1;
          break;
        }
      }
      ReqStream *req = req_by_id(&table, stream_id, 0);
      if (end_stream && req != NULL && !after_reset) {
        if (strcmp(req->path, "/bidi-a") == 0) {
          if (!req_body_equals(req, expected_a, 80000)) {
            fail_line("connection %d /bidi-a request body mismatch: got %zu octets", conn->conn_id,
                      req->body_len);
            result = -1;
          } else {
            out_line("REQUEST_BODY_OK %d %u /bidi-a %zu\n", conn->conn_id, stream_id, 80000);
            out_line("REQUEST_END %d %u /bidi-a %zu\n", conn->conn_id, stream_id, 80000);
            a_body_ok = 1;
          }
          if (send_fields(conn, stream_id, bidi_a_trailers,
                          sizeof bidi_a_trailers / sizeof bidi_a_trailers[0], 0,
                          FLAG_END_STREAM) != 0) {
            fail_line("connection %d sending /bidi-a trailers failed", conn->conn_id);
            result = -1;
          } else {
            out_line("RESPONSE_TRAILERS %u %zu\n", stream_id,
                     sizeof bidi_a_trailers / sizeof bidi_a_trailers[0]);
          }
        } else if (strcmp(req->path, "/bidi-b") == 0) {
          if (!req_body_equals(req, expected_b, sizeof expected_b - 1)) {
            fail_line("connection %d /bidi-b request body mismatch: got %zu octets",
                      conn->conn_id, req->body_len);
            result = -1;
          } else {
            out_line("REQUEST_BODY_OK %d %u /bidi-b %zu\n", conn->conn_id, stream_id,
                     sizeof expected_b - 1);
            out_line("REQUEST_END %d %u /bidi-b %zu\n", conn->conn_id, stream_id,
                     sizeof expected_b - 1);
            b_body_ok = 1;
          }
          if (send_fields(conn, stream_id, bidi_b_headers,
                          sizeof bidi_b_headers / sizeof bidi_b_headers[0], 1, 0) != 0 ||
              send_data(conn, stream_id, b_response, sizeof b_response - 1, 0) != 0) {
            fail_line("connection %d sending the /bidi-b response failed", conn->conn_id);
            result = -1;
          } else {
            out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
            out_line("RESPONSE_DATA %u %zu 0\n", stream_id, sizeof b_response - 1);
            if (send_fields(conn, stream_id, bidi_b_trailers,
                            sizeof bidi_b_trailers / sizeof bidi_b_trailers[0], 0,
                            FLAG_END_STREAM) != 0) {
              fail_line("connection %d sending /bidi-b trailers failed", conn->conn_id);
              result = -1;
            } else {
              out_line("RESPONSE_TRAILERS %u %zu\n", stream_id,
                       sizeof bidi_b_trailers / sizeof bidi_b_trailers[0]);
            }
          }
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      uint32_t stream_id = 0, increment = 0;
      if (parse_window_update(conn, header, payload, length, &stream_id, &increment) != 0)
        result = -1;
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = 0, code = 0;
      if (parse_client_rst(conn, &table, header, payload, length, &stream_id, &code) != 0)
        result = -1;
      free(payload);
      continue;
    }
    int handled = answer_generic_control(conn, header, payload, length);
    if (handled < 0) {
      result = -1;
      free(payload);
      break;
    }
    if (handled == 0 && type == FRAME_GOAWAY) {
      free(payload);
      continue;
    }
    if (handled == 0) {
      fail_line("connection %d unexpected frame type %u", conn->conn_id, type);
      result = -1;
    }
    free(payload);
  }
  if (result == 0 && (!early_sent || a_id == 0 || b_id == 0 || !a_body_ok || !b_body_ok)) {
    fail_line("connection %d did not complete both /bidi-a and /bidi-b exchanges", conn->conn_id);
    result = -1;
  }
  emit_data_after_rst(&table);
  free(expected_a);
  return result;
}

/* ---- Mode: nonretaining-credit ---- */

static unsigned char credit_data_byte(size_t index) {
  return (unsigned char)((index * 29 + 11) % 251);
}

static unsigned char *make_credit_data(size_t length) {
  unsigned char *bytes = malloc(length);
  if (bytes == NULL)
    return NULL;
  for (size_t index = 0; index < length; index++)
    bytes[index] = credit_data_byte(index);
  return bytes;
}

static int send_credit_sibling(Conn *conn, uint32_t b_id, int *b_served, int *result) {
  if (*b_served || b_id == 0)
    return 0;
  static const unsigned char sibling_body[] = "sibling";
  if (send_fields(conn, b_id, credit_sibling_headers,
                  sizeof credit_sibling_headers / sizeof credit_sibling_headers[0], 1, 0) != 0 ||
      send_data(conn, b_id, sibling_body, sizeof sibling_body - 1, 1) != 0) {
    fail_line("connection %d sending the /credit-sibling response failed", conn->conn_id);
    *result = -1;
    return -1;
  }
  out_line("RESPONSE_HEAD %u 200 0\n", b_id);
  out_line("RESPONSE_DATA %u %zu 1\n", b_id, sizeof sibling_body - 1);
  *b_served = 1;
  return 0;
}

static int serve_nonretaining_credit_body(Conn *conn) {
  ReqTable table;
  memset(&table, 0, sizeof table);
  int result = 0;
  uint32_t a_id = 0;
  uint32_t b_id = 0;
  uint32_t reuse_id = 0;
  int a_response_sent = 0;
  int a_body_ok = 0;
  int b_served = 0;
  int conn_update_seen = 0;
  int before_pop_printed = 0;
  int a_pre_line_updates = 0;
  int a_after_pop_updates = 0;
  int a_trailers_sent = 0;
  int reuse_served = 0;
  static const unsigned char expected_a[] = "credit-request-a";
  static const unsigned char reuse_body[] = "credit-reuse";
  unsigned char *credit_body = make_credit_data(4096);
  if (credit_body == NULL)
    return -1;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        result = -1;
        break;
      }
      payload = NULL;
      char path[256];
      uint32_t stream_id = frame_stream_id(header);
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn->conn_id,
                  stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      ReqStream *req = req_by_id(&table, stream_id, 1);
      if (req == NULL) {
        fail_line("too many streams to track");
        result = -1;
        break;
      }
      req->saw_headers = 1;
      snprintf(req->path, sizeof req->path, "%s", path);
      if ((header[4] & FLAG_END_STREAM) != 0)
        req->request_end = 1;
      out_line("REQUEST %d %u %s\n", conn->conn_id, stream_id, path);
      if (strcmp(path, "/credit-a") == 0) {
        a_id = stream_id;
      } else if (strcmp(path, "/credit-sibling") == 0) {
        b_id = stream_id;
        if (conn_update_seen) {
          send_credit_sibling(conn, b_id, &b_served, &result);
        }
      } else if (strcmp(path, "/credit-reuse") == 0) {
        reuse_id = stream_id;
        if (send_fields(conn, stream_id, credit_reuse_headers,
                        sizeof credit_reuse_headers / sizeof credit_reuse_headers[0], 1, 0) != 0 ||
            send_data(conn, stream_id, reuse_body, sizeof reuse_body - 1, 1) != 0) {
          fail_line("connection %d sending the /credit-reuse response failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
          out_line("RESPONSE_DATA %u %zu 1\n", stream_id, sizeof reuse_body - 1);
          reuse_served = 1;
        }
      } else {
        fail_line("connection %d saw unexpected request path %s", conn->conn_id, path);
        result = -1;
      }
      continue;
    }
    if (type == FRAME_DATA) {
      int end_stream = 0;
      int after_reset = receive_request_data(conn, &table, header, payload, length, &end_stream);
      if (after_reset < 0) {
        free(payload);
        result = -1;
        break;
      }
      uint32_t stream_id = frame_stream_id(header);
      if (stream_id != a_id) {
        fail_line("connection %d received request DATA on unexpected stream %u", conn->conn_id,
                  stream_id);
        result = -1;
      } else if (end_stream && !after_reset) {
        ReqStream *req = req_by_id(&table, stream_id, 0);
        if (req == NULL || !req_body_equals(req, expected_a, sizeof expected_a - 1)) {
          fail_line("connection %d /credit-a request body mismatch: got %zu octets",
                    conn->conn_id, req == NULL ? 0 : req->body_len);
          result = -1;
        } else {
          out_line("REQUEST_BODY_OK %d %u /credit-a %zu\n", conn->conn_id, stream_id,
                   sizeof expected_a - 1);
          out_line("REQUEST_END %d %u /credit-a %zu\n", conn->conn_id, stream_id,
                   sizeof expected_a - 1);
          a_body_ok = 1;
        }
        if (send_fields(conn, stream_id, credit_a_headers,
                        sizeof credit_a_headers / sizeof credit_a_headers[0], 1, 0) != 0 ||
            send_data(conn, stream_id, credit_body, 4096, 0) != 0) {
          fail_line("connection %d sending the /credit-a response failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
          out_line("RESPONSE_DATA %u 4096 0\n", stream_id);
          a_response_sent = 1;
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      uint32_t stream_id = 0, increment = 0;
      if (parse_window_update(conn, header, payload, length, &stream_id, &increment) != 0) {
        result = -1;
        free(payload);
        continue;
      }
      if (a_id != 0 && stream_id == a_id) {
        if (!before_pop_printed) {
          if (a_response_sent)
            a_pre_line_updates++;
        } else {
          a_after_pop_updates++;
          if (before_pop_printed && a_pre_line_updates != 0) {
            fail_line("connection %d /credit-a stream update arrived before consumption",
                      conn->conn_id);
            result = -1;
          }
          if (a_after_pop_updates > 1) {
            fail_line("connection %d received more than one /credit-a stream WINDOW_UPDATE",
                      conn->conn_id);
            result = -1;
          } else if (increment != 4096) {
            fail_line("connection %d /credit-a stream WINDOW_UPDATE increment %u, expected 4096",
                      conn->conn_id, increment);
            result = -1;
          } else if (a_pre_line_updates == 0 && !a_trailers_sent) {
            out_line("STREAM_UPDATE_OK %u 4096\n", a_id);
            if (send_fields(conn, a_id, credit_a_trailers,
                            sizeof credit_a_trailers / sizeof credit_a_trailers[0], 0,
                            FLAG_END_STREAM) != 0) {
              fail_line("connection %d sending /credit-a trailers failed", conn->conn_id);
              result = -1;
            } else {
              out_line("RESPONSE_TRAILERS %u %zu\n", a_id,
                       sizeof credit_a_trailers / sizeof credit_a_trailers[0]);
              a_trailers_sent = 1;
            }
          }
        }
      }
      if (stream_id == 0 && increment == 4096 && a_response_sent && !conn_update_seen) {
        conn_update_seen = 1;
        before_pop_printed = 1;
        out_line("STREAM_UPDATE_BEFORE_POP %u %d\n", a_id, a_pre_line_updates);
        if (a_pre_line_updates != 0) {
          fail_line("connection %d /credit-a had %d stream updates before consumption",
                    conn->conn_id, a_pre_line_updates);
          result = -1;
        }
        send_credit_sibling(conn, b_id, &b_served, &result);
      }
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = 0, code = 0;
      if (parse_client_rst(conn, &table, header, payload, length, &stream_id, &code) != 0)
        result = -1;
      fail_line("connection %d received unexpected client RST_STREAM on stream %u", conn->conn_id,
                stream_id);
      result = -1;
      free(payload);
      continue;
    }
    int handled = answer_generic_control(conn, header, payload, length);
    if (handled < 0) {
      result = -1;
      free(payload);
      break;
    }
    if (handled == 0 && type == FRAME_GOAWAY) {
      free(payload);
      continue;
    }
    if (handled == 0) {
      fail_line("connection %d unexpected frame type %u", conn->conn_id, type);
      result = -1;
    }
    free(payload);
  }
  if (result == 0 &&
      (!a_body_ok || a_id == 0 || b_id == 0 || !a_response_sent || !b_served ||
       !conn_update_seen || !before_pop_printed || a_pre_line_updates != 0 ||
       a_after_pop_updates != 1 || !a_trailers_sent || reuse_id == 0 || !reuse_served)) {
    fail_line("connection %d did not complete the nonretaining-credit script", conn->conn_id);
    result = -1;
  }
  emit_data_after_rst(&table);
  free(credit_body);
  return result;
}

/* ---- Mode: headers-only ---- */

static int serve_headers_only_body(Conn *conn) {
  ReqTable table;
  memset(&table, 0, sizeof table);
  int result = 0;
  uint32_t request_id = 0;
  int body_ok = 0;
  int responded = 0;
  static const unsigned char expected[] = "headers-only-request";
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        result = -1;
        break;
      }
      payload = NULL;
      char path[256];
      uint32_t stream_id = frame_stream_id(header);
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn->conn_id,
                  stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      ReqStream *req = req_by_id(&table, stream_id, 1);
      if (req == NULL) {
        fail_line("too many streams to track");
        result = -1;
        break;
      }
      req->saw_headers = 1;
      snprintf(req->path, sizeof req->path, "%s", path);
      if ((header[4] & FLAG_END_STREAM) != 0)
        req->request_end = 1;
      out_line("REQUEST %d %u %s\n", conn->conn_id, stream_id, path);
      if (strcmp(path, "/headers-only") != 0) {
        fail_line("connection %d saw unexpected request path %s", conn->conn_id, path);
        result = -1;
      } else {
        request_id = stream_id;
      }
      continue;
    }
    if (type == FRAME_DATA) {
      int end_stream = 0;
      int after_reset = receive_request_data(conn, &table, header, payload, length, &end_stream);
      if (after_reset < 0) {
        free(payload);
        result = -1;
        break;
      }
      uint32_t stream_id = frame_stream_id(header);
      if (end_stream && !after_reset) {
        ReqStream *req = req_by_id(&table, stream_id, 0);
        if (req == NULL || !req_body_equals(req, expected, sizeof expected - 1)) {
          fail_line("connection %d /headers-only request body mismatch: got %zu octets",
                    conn->conn_id, req == NULL ? 0 : req->body_len);
          result = -1;
        } else {
          out_line("REQUEST_BODY_OK %d %u /headers-only %zu\n", conn->conn_id, stream_id,
                   sizeof expected - 1);
          out_line("REQUEST_END %d %u /headers-only %zu\n", conn->conn_id, stream_id,
                   sizeof expected - 1);
          body_ok = 1;
        }
        if (send_fields(conn, stream_id, headers_only_headers,
                        sizeof headers_only_headers / sizeof headers_only_headers[0], 1,
                        FLAG_END_STREAM) != 0) {
          fail_line("connection %d sending the /headers-only response failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_HEAD %u 200 1\n", stream_id);
          responded = 1;
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      uint32_t stream_id = 0, increment = 0;
      if (parse_window_update(conn, header, payload, length, &stream_id, &increment) != 0)
        result = -1;
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = 0, code = 0;
      if (parse_client_rst(conn, &table, header, payload, length, &stream_id, &code) != 0)
        result = -1;
      fail_line("connection %d received unexpected client RST_STREAM on stream %u", conn->conn_id,
                stream_id);
      result = -1;
      free(payload);
      continue;
    }
    int handled = answer_generic_control(conn, header, payload, length);
    if (handled < 0) {
      result = -1;
      free(payload);
      break;
    }
    if (handled == 0 && type == FRAME_GOAWAY) {
      free(payload);
      continue;
    }
    if (handled == 0) {
      fail_line("connection %d unexpected frame type %u", conn->conn_id, type);
      result = -1;
    }
    free(payload);
  }
  if (result == 0 && (request_id == 0 || !body_ok || !responded)) {
    fail_line("connection %d did not complete the headers-only script", conn->conn_id);
    result = -1;
  }
  emit_data_after_rst(&table);
  return result;
}

/* ---- Modes: cancel-gated-body / deadline-gated-body ---- */

static int serve_signal_gated_body(Conn *conn, const char *mode) {
  int is_deadline = strcmp(mode, "deadline-gated-body") == 0;
  const char *path_a = is_deadline ? "/deadline-source" : "/cancel-source";
  const char *path_b = is_deadline ? "/deadline-sibling" : "/cancel-sibling";
  const char *first_piece = is_deadline ? "first-deadline-piece" : "first-cancel-piece";
  size_t first_piece_len = strlen(first_piece);
  static const unsigned char sibling_body[] = "sibling";
  ReqTable table;
  memset(&table, 0, sizeof table);
  int result = 0;
  uint32_t a_id = 0;
  uint32_t b_id = 0;
  int first_logged = 0;
  int b_served = 0;
  int a_rst_count = 0;
  int a_rst_code_ok = 0;
  int other_rst_count = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        result = -1;
        break;
      }
      payload = NULL;
      char path[256];
      uint32_t stream_id = frame_stream_id(header);
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn->conn_id,
                  stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      ReqStream *req = req_by_id(&table, stream_id, 1);
      if (req == NULL) {
        fail_line("too many streams to track");
        result = -1;
        break;
      }
      req->saw_headers = 1;
      snprintf(req->path, sizeof req->path, "%s", path);
      if ((header[4] & FLAG_END_STREAM) != 0)
        req->request_end = 1;
      out_line("REQUEST %d %u %s\n", conn->conn_id, stream_id, path);
      if (strcmp(path, path_a) == 0) {
        a_id = stream_id;
      } else if (strcmp(path, path_b) == 0) {
        b_id = stream_id;
        if (send_fields(conn, stream_id, sibling_headers,
                        sizeof sibling_headers / sizeof sibling_headers[0], 1, 0) != 0 ||
            send_data(conn, stream_id, sibling_body, sizeof sibling_body - 1, 1) != 0) {
          fail_line("connection %d sending the sibling response failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
          out_line("RESPONSE_DATA %u %zu 1\n", stream_id, sizeof sibling_body - 1);
          b_served = 1;
        }
      } else {
        fail_line("connection %d saw unexpected request path %s", conn->conn_id, path);
        result = -1;
      }
      continue;
    }
    if (type == FRAME_DATA) {
      int end_stream = 0;
      int after_reset = receive_request_data(conn, &table, header, payload, length, &end_stream);
      if (after_reset < 0) {
        free(payload);
        result = -1;
        break;
      }
      uint32_t stream_id = frame_stream_id(header);
      ReqStream *req = req_by_id(&table, stream_id, 0);
      if (stream_id == a_id && req != NULL && !req->rst_by_client) {
        if (!first_logged && req->body_len >= first_piece_len) {
          if (req->body_len == first_piece_len &&
              memcmp(req->body, first_piece, first_piece_len) == 0) {
            out_line("FIRST_PIECE %u %zu\n", a_id, first_piece_len);
          } else {
            fail_line("connection %d source first piece mismatch", conn->conn_id);
            result = -1;
          }
          first_logged = 1;
        }
        if (end_stream) {
          fail_line("connection %d source stream ended before the signal", conn->conn_id);
          result = -1;
        }
      } else if (stream_id != a_id) {
        fail_line("connection %d received unexpected request DATA on stream %u", conn->conn_id,
                  stream_id);
        result = -1;
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      uint32_t stream_id = 0, increment = 0;
      if (parse_window_update(conn, header, payload, length, &stream_id, &increment) != 0)
        result = -1;
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = 0, code = 0;
      if (parse_client_rst(conn, &table, header, payload, length, &stream_id, &code) != 0)
        result = -1;
      if (stream_id == a_id) {
        a_rst_count++;
        if (a_rst_count > 1) {
          fail_line("connection %d received a second client RST_STREAM on the source stream %u",
                    conn->conn_id, stream_id);
          result = -1;
        }
        if (code == CANCEL_CODE)
          a_rst_code_ok = 1;
        else {
          fail_line("connection %d source RST_STREAM code %u, expected CANCEL %u", conn->conn_id,
                    code, CANCEL_CODE);
          result = -1;
        }
        if (!first_logged) {
          fail_line("connection %d source RST_STREAM arrived before the first piece", conn->conn_id);
          result = -1;
        }
      } else {
        other_rst_count++;
        fail_line("connection %d client RST_STREAM on non-source stream %u", conn->conn_id,
                  stream_id);
        result = -1;
      }
      free(payload);
      continue;
    }
    int handled = answer_generic_control(conn, header, payload, length);
    if (handled < 0) {
      result = -1;
      free(payload);
      break;
    }
    if (handled == 0 && type == FRAME_GOAWAY) {
      free(payload);
      continue;
    }
    if (handled == 0) {
      fail_line("connection %d unexpected frame type %u", conn->conn_id, type);
      result = -1;
    }
    free(payload);
  }
  if (result == 0 &&
      (a_id == 0 || b_id == 0 || !first_logged || !b_served || a_rst_count != 1 ||
       !a_rst_code_ok || other_rst_count != 0)) {
    fail_line("connection %d did not complete the %s script", conn->conn_id, mode);
    result = -1;
  }
  ReqStream *source = req_by_id(&table, a_id, 0);
  if (source != NULL && source->data_after_rst != 0) {
    fail_line("connection %d received %d DATA frame(s) after the source reset", conn->conn_id,
              source->data_after_rst);
    result = -1;
  }
  emit_data_after_rst(&table);
  return result;
}

/* ---- Modes: interleaved-burst / interleaved-burst-keyupdate ---- */

static int serve_interleaved_burst_body(Conn *conn, const char *mode) {
  int keyupdate = strcmp(mode, "interleaved-burst-keyupdate") == 0;
  static const size_t pieces = 8;
  static const size_t piece_size = 2048;
  static const size_t a_burst_size = 1024;
  static const size_t b_burst_size = 512;
  ReqTable table;
  memset(&table, 0, sizeof table);
  int result = 0;
  uint32_t a_id = 0;
  uint32_t b_id = 0;
  int a_head_sent = 0;
  int b_head_sent = 0;
  size_t bursts_sent = 0;
  int a_body_ok = 0;
  int a_trailers_sent = 0;
  int b_trailers_sent = 0;
  unsigned char *expected_a = malloc(pieces * piece_size);
  unsigned char *a_burst = malloc(a_burst_size);
  unsigned char *b_burst = malloc(b_burst_size);
  if (expected_a == NULL || a_burst == NULL || b_burst == NULL) {
    free(expected_a);
    free(a_burst);
    free(b_burst);
    return -1;
  }
  for (size_t index = 0; index < pieces; index++)
    memset(expected_a + index * piece_size, (unsigned char)(index + 1), piece_size);
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, header, &payload, &length) != 0)
      break;
    unsigned type = header[3];
    if (type == FRAME_HEADERS) {
      unsigned char *block = NULL;
      size_t block_len = 0;
      if (read_headers_block(conn, header, payload, length, &block, &block_len) != 0) {
        result = -1;
        break;
      }
      payload = NULL;
      char path[256];
      uint32_t stream_id = frame_stream_id(header);
      if (decode_path(block, block_len, path, sizeof path) != 0) {
        fail_line("connection %d could not decode the :path of stream %u", conn->conn_id,
                  stream_id);
        free(block);
        result = -1;
        break;
      }
      free(block);
      ReqStream *req = req_by_id(&table, stream_id, 1);
      if (req == NULL) {
        fail_line("too many streams to track");
        result = -1;
        break;
      }
      req->saw_headers = 1;
      snprintf(req->path, sizeof req->path, "%s", path);
      if ((header[4] & FLAG_END_STREAM) != 0)
        req->request_end = 1;
      out_line("REQUEST %d %u %s\n", conn->conn_id, stream_id, path);
      if (strcmp(path, "/burst-a") == 0) {
        a_id = stream_id;
        if (!keyupdate) {
          if (send_fields(conn, stream_id, burst_a_headers,
                          sizeof burst_a_headers / sizeof burst_a_headers[0], 1, 0) != 0) {
            fail_line("connection %d sending the /burst-a response head failed", conn->conn_id);
            result = -1;
          } else {
            out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
            a_head_sent = 1;
          }
        }
      } else if (strcmp(path, "/burst-b") == 0) {
        b_id = stream_id;
        if (send_fields(conn, stream_id, burst_b_headers,
                        sizeof burst_b_headers / sizeof burst_b_headers[0], 1, 0) != 0) {
          fail_line("connection %d sending the /burst-b response head failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_HEAD %u 200 0\n", stream_id);
          b_head_sent = 1;
        }
      } else {
        fail_line("connection %d saw unexpected request path %s", conn->conn_id, path);
        result = -1;
      }
      continue;
    }
    if (type == FRAME_DATA) {
      int end_stream = 0;
      int after_reset = receive_request_data(conn, &table, header, payload, length, &end_stream);
      if (after_reset < 0) {
        free(payload);
        result = -1;
        break;
      }
      uint32_t stream_id = frame_stream_id(header);
      ReqStream *req = req_by_id(&table, stream_id, 0);
      if (stream_id != a_id || req == NULL || after_reset) {
        fail_line("connection %d received unexpected request DATA on stream %u", conn->conn_id,
                  stream_id);
        result = -1;
        free(payload);
        continue;
      }
      if (keyupdate && !a_head_sent) {
        if (SSL_key_update(conn->ssl, SSL_KEY_UPDATE_REQUESTED) != 1) {
          fail_line("connection %d SSL_key_update failed", conn->conn_id);
          result = -1;
        }
        if (send_fields(conn, a_id, burst_a_headers,
                        sizeof burst_a_headers / sizeof burst_a_headers[0], 1, 0) != 0) {
          fail_line("connection %d sending the /burst-a response head failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_HEAD %u 200 0\n", a_id);
          a_head_sent = 1;
          out_line("KEYUPDATE_SENT %u\n", a_id);
        }
      }
      size_t completed = req->body_len / piece_size;
      if (completed > pieces)
        completed = pieces;
      while (bursts_sent < completed) {
        if (b_id == 0) {
          fail_line("connection %d /burst-b HEADERS missing before /burst-a DATA", conn->conn_id);
          result = -1;
          break;
        }
        memset(a_burst, (unsigned char)(0x61 + bursts_sent), a_burst_size);
        memset(b_burst, (unsigned char)(0x41 + bursts_sent), b_burst_size);
        if (send_data(conn, a_id, a_burst, a_burst_size, 0) != 0 ||
            send_data(conn, b_id, b_burst, b_burst_size, 0) != 0) {
          fail_line("connection %d sending interleaved response bursts failed", conn->conn_id);
          result = -1;
          break;
        }
        out_line("RESPONSE_DATA %u %zu 0\n", a_id, a_burst_size);
        out_line("RESPONSE_DATA %u %zu 0\n", b_id, b_burst_size);
        bursts_sent++;
      }
      if (end_stream) {
        if (!req_body_equals(req, expected_a, pieces * piece_size)) {
          fail_line("connection %d /burst-a request body mismatch: got %zu octets", conn->conn_id,
                    req->body_len);
          result = -1;
        } else {
          out_line("REQUEST_BODY_OK %d %u /burst-a %zu\n", conn->conn_id, stream_id,
                   pieces * piece_size);
          out_line("REQUEST_END %d %u /burst-a %zu\n", conn->conn_id, stream_id,
                   pieces * piece_size);
          a_body_ok = 1;
        }
        if (bursts_sent != pieces) {
          fail_line("connection %d sent %zu of %zu /burst-a response bursts", conn->conn_id,
                    bursts_sent, pieces);
          result = -1;
        }
        if (send_fields(conn, a_id, burst_a_trailers,
                        sizeof burst_a_trailers / sizeof burst_a_trailers[0], 0,
                        FLAG_END_STREAM) != 0) {
          fail_line("connection %d sending /burst-a trailers failed", conn->conn_id);
          result = -1;
        } else {
          out_line("RESPONSE_TRAILERS %u %zu\n", a_id,
                   sizeof burst_a_trailers / sizeof burst_a_trailers[0]);
          a_trailers_sent = 1;
        }
        if (b_id != 0) {
          if (send_fields(conn, b_id, burst_b_trailers,
                          sizeof burst_b_trailers / sizeof burst_b_trailers[0], 0,
                          FLAG_END_STREAM) != 0) {
            fail_line("connection %d sending /burst-b trailers failed", conn->conn_id);
            result = -1;
          } else {
            out_line("RESPONSE_TRAILERS %u %zu\n", b_id,
                     sizeof burst_b_trailers / sizeof burst_b_trailers[0]);
            b_trailers_sent = 1;
          }
        }
      }
      free(payload);
      continue;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      uint32_t stream_id = 0, increment = 0;
      if (parse_window_update(conn, header, payload, length, &stream_id, &increment) != 0)
        result = -1;
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      uint32_t stream_id = 0, code = 0;
      if (parse_client_rst(conn, &table, header, payload, length, &stream_id, &code) != 0)
        result = -1;
      fail_line("connection %d received unexpected client RST_STREAM on stream %u", conn->conn_id,
                stream_id);
      result = -1;
      free(payload);
      continue;
    }
    int handled = answer_generic_control(conn, header, payload, length);
    if (handled < 0) {
      result = -1;
      free(payload);
      break;
    }
    if (handled == 0 && type == FRAME_GOAWAY) {
      free(payload);
      continue;
    }
    if (handled == 0) {
      fail_line("connection %d unexpected frame type %u", conn->conn_id, type);
      result = -1;
    }
    free(payload);
  }
  if (result == 0 &&
      (a_id == 0 || b_id == 0 || !a_head_sent || !b_head_sent || !a_body_ok ||
       bursts_sent != pieces || !a_trailers_sent || !b_trailers_sent)) {
    fail_line("connection %d did not complete the %s script", conn->conn_id, mode);
    result = -1;
  }
  emit_data_after_rst(&table);
  free(expected_a);
  free(a_burst);
  free(b_burst);
  return result;
}

/* ---- Per-connection TLS setup, dispatch and close ---- */

static int serve_connection(SSL_CTX *ctx, int fd, int conn_id, const char *mode) {
  Conn conn;
  AlpnObs obs;
  if (!tls_accept_conn(ctx, fd, conn_id, &conn, &obs)) {
    out_line("CLOSE %d\n", conn_id);
    conn_close_tls(&conn, 0);
    return -1;
  }
  int result = 0;
  if (send_server_settings(&conn) != 0) {
    fail_line("connection %d sending server SETTINGS failed", conn_id);
    result = -1;
  } else if (read_preface_and_settings(&conn) != 0) {
    result = -1;
  } else if (strcmp(mode, "bidi-early-response") == 0) {
    result = serve_bidi_early_response_body(&conn);
  } else if (strcmp(mode, "nonretaining-credit") == 0) {
    result = serve_nonretaining_credit_body(&conn);
  } else if (strcmp(mode, "headers-only") == 0) {
    result = serve_headers_only_body(&conn);
  } else if (strcmp(mode, "cancel-gated-body") == 0 ||
             strcmp(mode, "deadline-gated-body") == 0) {
    result = serve_signal_gated_body(&conn, mode);
  } else if (strcmp(mode, "interleaved-burst") == 0 ||
             strcmp(mode, "interleaved-burst-keyupdate") == 0) {
    result = serve_interleaved_burst_body(&conn, mode);
  } else {
    fail_line("unknown mode %s", mode);
    result = -1;
  }
  out_line("CLOSE %d\n", conn_id);
  conn_close_tls(&conn, 1);
  return result;
}

typedef struct {
  SSL_CTX *ctx;
  int fd;
  int conn_id;
  const char *mode;
  int ok;
} ServeArg;

static void *serve_thread(void *argument) {
  ServeArg *arg = (ServeArg *)argument;
  arg->ok = serve_connection(arg->ctx, arg->fd, arg->conn_id, arg->mode) == 0;
  return NULL;
}

/* ---- Main ---- */

static SSL_CTX *make_tls_context(const char *cert, const char *key) {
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
    else if (mode == NULL)
      mode = argv[index];
    else {
      fail_line("unexpected argument %s", argv[index]);
      return 2;
    }
  }
  if (mode == NULL || cert == NULL || key == NULL) {
    fail_line("usage: https-h2-streaming-peer <mode> --cert <pem> --key <pem>");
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
    perror("https-h2-streaming-peer: socket");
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
    perror("https-h2-streaming-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 16) != 0) {
    perror("https-h2-streaming-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("https-h2-streaming-peer: getsockname");
    close(listener);
    return 1;
  }
  out_line("PORT %u\n", (unsigned)ntohs(address.sin_port));
  out_line("LISTENING\n");
  SSL_CTX *ctx = make_tls_context(cert, key);
  if (ctx == NULL) {
    close(listener);
    return 1;
  }
  pthread_t threads[16];
  ServeArg *args[16] = {0};
  int thread_count = 0;
  int result = 0;
  for (;;) {
    int fd = accept_or_stop(listener);
    if (fd == -1)
      break;
    if (fd < 0) {
      result = -1;
      break;
    }
    if (thread_count >= 16) {
      fail_line("too many accepted connections");
      close(fd);
      result = -1;
      break;
    }
    pthread_mutex_lock(&accept_count_lock);
    int conn_id = accepted_total++;
    pthread_mutex_unlock(&accept_count_lock);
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
    if (pthread_create(&threads[thread_count], NULL, serve_thread, arg) != 0) {
      free(arg);
      close(fd);
      result = -1;
      break;
    }
    args[thread_count] = arg;
    thread_count++;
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
  close(listener);
  SSL_CTX_free(ctx);
  if (result == 0)
    out_line("DONE\n");
  return result == 0 ? 0 : 1;
}
