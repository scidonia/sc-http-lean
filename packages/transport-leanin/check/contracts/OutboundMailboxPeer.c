/*
  A loopback HTTP/2 peer for the outbound mailbox behavior contract.

  Usage: outbound-mailbox-peer serve <withhold>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>` and flushes, accepts one
  connection, reads the client connection preface and SETTINGS frame, sends a valid empty server
  SETTINGS frame and acknowledges the client SETTINGS, acknowledges PING and further non-ack
  SETTINGS frames, ignores WINDOW_UPDATE, and serves request streams until the client closes the
  connection, then exits 0. It uses plaintext h2c only, requires no TLS library, reads no clock,
  and never binds an interface other than loopback.

  The peer does not decode HPACK request paths. It labels each new client request stream by its
  arrival ordinal 0, 1, 2, ... and prints one `REQ <ordinal>` line per request HEADERS. A
  RST_STREAM frame prints `RST <ordinal> <code>`. When a request reaches END_STREAM (HEADERS with
  END_STREAM, or DATA with END_STREAM), the peer answers 200 (`0x88` header block) with a single
  DATA frame carrying the exact accumulated request body octets when non-empty, otherwise the
  decimal ordinal string. `<withhold>` is `none` or an ordinal: a withheld ordinal is recorded
  and printed (`REQ <ordinal>`) but receives no response.

  Wire or parse errors print a diagnostic to stderr and exit nonzero.
*/

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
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
  FRAME_PRIORITY = 0x2,
  FRAME_RST_STREAM = 0x3,
  FRAME_SETTINGS = 0x4,
  FRAME_PUSH_PROMISE = 0x5,
  FRAME_PING = 0x6,
  FRAME_GOAWAY = 0x7,
  FRAME_WINDOW_UPDATE = 0x8,
  FRAME_CONTINUATION = 0x9
};

#define FLAG_END_STREAM 0x1
#define FLAG_ACK 0x1
#define FLAG_END_HEADERS 0x4

#define MAX_STREAMS 512

static const unsigned char connection_preface[24] = {
  'P', 'R', 'I', ' ', '*', ' ', 'H', 'T', 'T', 'P', '/', '2', '.', '0', '\r', '\n',
  '\r', '\n', 'S', 'M', '\r', '\n', '\r', '\n'
};

typedef struct {
  uint32_t stream_id;
  int ordinal;
  int ended;
  int responded;
  unsigned char *body;
  size_t body_len;
  size_t body_cap;
} stream_state;

static stream_state streams[MAX_STREAMS];
static int stream_count = 0;
static int withheld_ordinal = -1;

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

/* Read exactly length octets. Returns 0 on success, 1 when the connection ended cleanly at the
 * start of the read, 2 when it ended partway, and -1 on a receive error. */
static int recv_full(int fd, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    ssize_t received = recv(fd, buffer + used, length - used, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    if (received == 0)
      return used == 0 ? 1 : 2;
    used += (size_t)received;
  }
  return 0;
}

/* Append one frame to a contiguous outgoing buffer: the 24-bit payload length, type, flags, the
 * 31-bit stream identifier, then the payload octets. */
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

static int send_frame(int fd, unsigned type, unsigned flags, uint32_t stream_id,
                      const unsigned char *payload, size_t length) {
  size_t total = 9 + length;
  unsigned char *frame = malloc(total == 0 ? 1 : total);
  if (frame == NULL) {
    fprintf(stderr, "outbound-mailbox-peer: frame allocation failed\n");
    return -1;
  }
  size_t used = 0;
  if (append_frame(frame, &used, type, flags, stream_id, payload, length) != 0) {
    free(frame);
    fprintf(stderr, "outbound-mailbox-peer: frame length out of range\n");
    return -1;
  }
  int result = send_all(fd, frame, used);
  free(frame);
  if (result != 0) {
    fprintf(stderr, "outbound-mailbox-peer: send failed: %s\n", strerror(errno));
    return -1;
  }
  return 0;
}

/* Read one frame header and its payload. The payload buffer is heap-allocated and the caller
 * frees it. Returns 0 on success, 1 on a clean connection end, and -1 on a receive or wire
 * error (after printing a diagnostic). */
static int read_frame(int fd, unsigned char header[9], unsigned char **payload_out,
                      size_t *length_out) {
  int received = recv_full(fd, header, 9);
  if (received == 1)
    return 1;
  if (received == 2) {
    fprintf(stderr, "outbound-mailbox-peer: connection ended partway through a frame header\n");
    return -1;
  }
  if (received < 0) {
    fprintf(stderr, "outbound-mailbox-peer: frame header read failed: %s\n", strerror(errno));
    return -1;
  }
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  if (length > (16u * 1024u * 1024u)) {
    fprintf(stderr, "outbound-mailbox-peer: frame payload length %zu exceeds the limit\n", length);
    return -1;
  }
  unsigned char *payload = malloc(length == 0 ? 1 : length);
  if (payload == NULL) {
    fprintf(stderr, "outbound-mailbox-peer: frame payload allocation failed\n");
    return -1;
  }
  if (length > 0) {
    received = recv_full(fd, payload, length);
    if (received != 0) {
      free(payload);
      if (received == 1 || received == 2)
        fprintf(stderr, "outbound-mailbox-peer: connection ended partway through a frame payload\n");
      else
        fprintf(stderr, "outbound-mailbox-peer: frame payload read failed: %s\n", strerror(errno));
      return -1;
    }
  }
  *payload_out = payload;
  *length_out = length;
  return 0;
}

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* Send the server's empty initial SETTINGS frame. */
static int send_server_settings(int fd) {
  return send_frame(fd, FRAME_SETTINGS, 0, 0, NULL, 0);
}

/* Send an empty SETTINGS acknowledgement. */
static int send_settings_ack(int fd) {
  return send_frame(fd, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0);
}

/* Consume the client preface and initial SETTINGS frame. Returns 0 on success, 1 on a clean
 * connection end before the preface, and -1 on a wire error (after a diagnostic). */
static int read_client_hello(int fd) {
  unsigned char preface[24];
  int received = recv_full(fd, preface, sizeof preface);
  if (received == 1)
    return 1;
  if (received == 2) {
    fprintf(stderr, "outbound-mailbox-peer: connection ended partway through the client preface\n");
    return -1;
  }
  if (received < 0) {
    fprintf(stderr, "outbound-mailbox-peer: client preface read failed: %s\n", strerror(errno));
    return -1;
  }
  if (memcmp(preface, connection_preface, sizeof preface) != 0) {
    fprintf(stderr, "outbound-mailbox-peer: client preface did not match HTTP/2 prior knowledge\n");
    return -1;
  }
  unsigned char header[9];
  unsigned char *payload = NULL;
  size_t length = 0;
  received = read_frame(fd, header, &payload, &length);
  if (received != 0)
    return received == 1 ? 1 : -1;
  free(payload);
  if (header[3] != FRAME_SETTINGS) {
    fprintf(stderr, "outbound-mailbox-peer: client first frame was type %u, not SETTINGS\n",
            (unsigned)header[3]);
    return -1;
  }
  if (header[4] & FLAG_ACK) {
    fprintf(stderr, "outbound-mailbox-peer: client initial SETTINGS carried ACK\n");
    return -1;
  }
  return 0;
}

static int find_stream_by_id(uint32_t stream_id) {
  for (int index = 0; index < stream_count; index++) {
    if (streams[index].stream_id == stream_id)
      return index;
  }
  return -1;
}

static int maybe_respond(int fd, stream_state *stream) {
  if (!stream->ended || stream->responded)
    return 0;
  stream->responded = 1;
  if (stream->ordinal == withheld_ordinal)
    return 0;
  unsigned char ordinal_text[32];
  const unsigned char *body;
  size_t body_len;
  if (stream->body_len > 0) {
    body = stream->body;
    body_len = stream->body_len;
  } else {
    int printed = snprintf((char *)ordinal_text, sizeof ordinal_text, "%d", stream->ordinal);
    if (printed < 0) {
      fprintf(stderr, "outbound-mailbox-peer: ordinal rendering failed\n");
      return -1;
    }
    body = ordinal_text;
    body_len = (size_t)printed;
  }
  static const unsigned char status_ok[] = {0x88};
  size_t total = 9 + sizeof status_ok + 9 + body_len;
  unsigned char *out = malloc(total);
  if (out == NULL) {
    fprintf(stderr, "outbound-mailbox-peer: response allocation failed\n");
    return -1;
  }
  size_t used = 0;
  if (append_frame(out, &used, FRAME_HEADERS, FLAG_END_HEADERS, stream->stream_id,
                   status_ok, sizeof status_ok) != 0 ||
      append_frame(out, &used, FRAME_DATA, FLAG_END_STREAM, stream->stream_id,
                   body, body_len) != 0) {
    free(out);
    fprintf(stderr, "outbound-mailbox-peer: response framing failed\n");
    return -1;
  }
  int result = send_all(fd, out, used);
  free(out);
  if (result != 0) {
    fprintf(stderr, "outbound-mailbox-peer: response send failed: %s\n", strerror(errno));
    return -1;
  }
  return 0;
}

static int new_stream(uint32_t stream_id) {
  if (stream_count >= MAX_STREAMS) {
    fprintf(stderr, "outbound-mailbox-peer: stream count exceeded %d\n", MAX_STREAMS);
    return -1;
  }
  int index = stream_count++;
  streams[index].stream_id = stream_id;
  streams[index].ordinal = index;
  streams[index].ended = 0;
  streams[index].responded = 0;
  streams[index].body = NULL;
  streams[index].body_len = 0;
  streams[index].body_cap = 0;
  printf("REQ %d\n", index);
  fflush(stdout);
  return index;
}

static int append_body(stream_state *stream, const unsigned char *payload, size_t length) {
  if (length == 0)
    return 0;
  size_t needed = stream->body_len + length;
  if (needed > stream->body_cap) {
    size_t capacity = stream->body_cap == 0 ? 1024 : stream->body_cap;
    while (capacity < needed)
      capacity *= 2;
    unsigned char *grown = realloc(stream->body, capacity);
    if (grown == NULL) {
      fprintf(stderr, "outbound-mailbox-peer: request body allocation failed\n");
      return -1;
    }
    stream->body = grown;
    stream->body_cap = capacity;
  }
  memcpy(stream->body + stream->body_len, payload, length);
  stream->body_len = needed;
  return 0;
}

/* Read frames until the client closes the connection, servicing each request stream. Returns 0
 * on a clean connection end and -1 on a wire or send error. */
static int serve_frames(int fd) {
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    size_t length = 0;
    int received = read_frame(fd, header, &payload, &length);
    if (received == 1)
      return 0;
    if (received != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream_id = frame_stream_id(header);
    int result = 0;
    switch (type) {
      case FRAME_SETTINGS:
        if (!(flags & FLAG_ACK))
          result = send_settings_ack(fd);
        break;
      case FRAME_PING:
        if (!(flags & FLAG_ACK)) {
          if (length != 8) {
            fprintf(stderr, "outbound-mailbox-peer: PING payload length %zu is not 8\n", length);
            result = -1;
            break;
          }
          result = send_frame(fd, FRAME_PING, FLAG_ACK, 0, payload, 8);
        }
        break;
      case FRAME_WINDOW_UPDATE:
      case FRAME_PRIORITY:
      case FRAME_CONTINUATION:
      case FRAME_GOAWAY:
        break;
      case FRAME_HEADERS: {
        if (stream_id == 0) {
          fprintf(stderr, "outbound-mailbox-peer: HEADERS named stream 0\n");
          result = -1;
          break;
        }
        int index = find_stream_by_id(stream_id);
        if (index < 0) {
          index = new_stream(stream_id);
          if (index < 0) {
            result = -1;
            break;
          }
        }
        if (flags & FLAG_END_STREAM) {
          streams[index].ended = 1;
          result = maybe_respond(fd, &streams[index]);
        }
        break;
      }
      case FRAME_DATA: {
        if (stream_id == 0) {
          fprintf(stderr, "outbound-mailbox-peer: DATA named stream 0\n");
          result = -1;
          break;
        }
        int index = find_stream_by_id(stream_id);
        if (index < 0) {
          fprintf(stderr, "outbound-mailbox-peer: DATA on unknown stream %u\n",
                  (unsigned)stream_id);
          result = -1;
          break;
        }
        if (append_body(&streams[index], payload, length) != 0) {
          result = -1;
          break;
        }
        if (flags & FLAG_END_STREAM) {
          streams[index].ended = 1;
          result = maybe_respond(fd, &streams[index]);
        }
        break;
      }
      case FRAME_RST_STREAM: {
        if (length != 4) {
          fprintf(stderr, "outbound-mailbox-peer: RST_STREAM payload length %zu is not 4\n",
                  length);
          result = -1;
          break;
        }
        if (stream_id == 0) {
          fprintf(stderr, "outbound-mailbox-peer: RST_STREAM named stream 0\n");
          result = -1;
          break;
        }
        int index = find_stream_by_id(stream_id);
        if (index < 0) {
          fprintf(stderr, "outbound-mailbox-peer: RST_STREAM for unknown stream %u\n",
                  (unsigned)stream_id);
          result = -1;
          break;
        }
        streams[index].responded = 1;
        uint32_t code = ((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                        ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
        printf("RST %d %u\n", streams[index].ordinal, (unsigned)code);
        fflush(stdout);
        break;
      }
      default:
        break;
    }
    free(payload);
    if (result != 0)
      return -1;
  }
}

/* Drive one accepted connection. Returns 0 on a clean client close, 1 when the client closed
 * before sending the preface, and -1 on a wire error. */
static int serve_connection(int fd) {
  int hello = read_client_hello(fd);
  if (hello == 1)
    return 1;
  if (hello != 0)
    return -1;
  if (send_server_settings(fd) != 0)
    return -1;
  if (send_settings_ack(fd) != 0)
    return -1;
  return serve_frames(fd);
}

static int parse_withhold(const char *text) {
  if (strcmp(text, "none") == 0)
    return -1;
  char *end = NULL;
  long value = strtol(text, &end, 10);
  if (end == text || *end != '\0' || value < 0 || value > MAX_STREAMS) {
    fprintf(stderr, "outbound-mailbox-peer: withhold must be `none` or an ordinal, got `%s`\n",
            text);
    return -2;
  }
  return (int)value;
}

int main(int argc, char **argv) {
  if (argc != 3 || strcmp(argv[1], "serve") != 0) {
    fprintf(stderr, "usage: %s serve <none|ordinal>\n", argv[0]);
    return 2;
  }
  withheld_ordinal = parse_withhold(argv[2]);
  if (withheld_ordinal == -2)
    return 2;
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("outbound-mailbox-peer: socket");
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
    perror("outbound-mailbox-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("outbound-mailbox-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("outbound-mailbox-peer: getsockname");
    close(listener);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int client;
  for (;;) {
    client = accept(listener, NULL, NULL);
    if (client < 0 && errno == EINTR)
      continue;
    break;
  }
  if (client < 0) {
    perror("outbound-mailbox-peer: accept");
    close(listener);
    return 1;
  }
  int served = serve_connection(client);
  close(client);
  close(listener);
  for (int index = 0; index < stream_count; index++)
    free(streams[index].body);
  return served == 0 || served == 1 ? 0 : 1;
}
