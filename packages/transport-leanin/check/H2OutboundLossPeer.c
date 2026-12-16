/*
  A loopback HTTP/2 peer for the outbound loss behavior contract.

  Usage: loss-peer <mode>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, accepts one connection,
  serves the scripted HTTP/2 byte sequence its mode names, drains the connection until the
  client ends it, and exits. It uses plaintext h2c only, requires no TLS library, and never
  reads an interface other than loopback.

  Modes:
    loss-goaway  read the client preface, SETTINGS and the two request HEADERS, then send one
                 GOAWAY frame with last-stream identifier 1 and error code 11 (the wire bytes the
                 shared fixture's `two-stream-goaway` mode serves), then drain
    loss-eof     the same handshake for two request HEADERS, then send FIN (`shutdown(SHUT_WR)`)
                 with no response frames and drain until the client closes
    loss-abrupt  the same handshake for two request HEADERS, then set `SO_LINGER` on/0 so the
                 connection close sends RST instead of FIN
    loss-stall   read the client preface and SETTINGS, send server SETTINGS, read one request
                 HEADERS, then hold the connection open sending nothing until the client closes
    reset-scoping  read the client preface, SETTINGS and two request HEADERS, then send
                 RST_STREAM with INTERNAL_ERROR (2) on the first-arrived stream while the
                 second-arrived stream receives a complete 200 response with body `ok`, then drain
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
  FRAME_RST_STREAM = 0x3,
  FRAME_SETTINGS = 0x4,
  FRAME_GOAWAY = 0x7
};

#define FLAG_END_STREAM 0x1
#define FLAG_END_HEADERS 0x4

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

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* Read frames until `count` request HEADERS have arrived, recording their stream identifiers in
 * the order the client emitted them. SETTINGS acknowledgements and other control frames between
 * the handshake and the requests are consumed. */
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

/* Send the server's empty initial SETTINGS frame. */
static int send_server_settings(int fd) {
  static const unsigned char settings[9] = {
    0x00, 0x00, 0x00, FRAME_SETTINGS, 0x00, 0x00, 0x00, 0x00, 0x00
  };
  return send_all(fd, settings, sizeof settings);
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

/* Issue one send() for the whole buffer, so the peer's response frames leave as a single
 * contiguous write. */
static int send_once(int fd, const unsigned char *data, size_t length) {
  for (;;) {
    ssize_t sent = send(fd, data, length, MSG_NOSIGNAL);
    if (sent < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    return sent == (ssize_t)length ? 0 : -1;
  }
}

/* Keep the connection open while the client finishes, so the case observes its own outcome
 * rather than a reset caused by the peer closing early. */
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

/* Send the peer's GOAWAY: last-stream identifier 1 and error code 11, the payload the shared
 * fixture's `two-stream-goaway` mode serves. */
static int send_goaway(int fd) {
  uint32_t last_stream_id = 1;
  uint32_t error_code = 11;
  unsigned char payload[8];
  payload[0] = (unsigned char)((last_stream_id >> 24) & 0x7fu);
  payload[1] = (unsigned char)((last_stream_id >> 16) & 0xffu);
  payload[2] = (unsigned char)((last_stream_id >> 8) & 0xffu);
  payload[3] = (unsigned char)(last_stream_id & 0xffu);
  payload[4] = (unsigned char)((error_code >> 24) & 0xffu);
  payload[5] = (unsigned char)((error_code >> 16) & 0xffu);
  payload[6] = (unsigned char)((error_code >> 8) & 0xffu);
  payload[7] = (unsigned char)(error_code & 0xffu);
  unsigned char frame[32];
  size_t used = 0;
  if (append_frame(frame, &used, FRAME_GOAWAY, 0, 0, payload, sizeof payload) != 0)
    return -1;
  return send_once(fd, frame, used);
}

static int serve_mode(int fd, const char *mode) {
  int goaway = strcmp(mode, "loss-goaway") == 0;
  int eof = strcmp(mode, "loss-eof") == 0;
  int abrupt = strcmp(mode, "loss-abrupt") == 0;
  int stall = strcmp(mode, "loss-stall") == 0;
  int reset_scoping = strcmp(mode, "reset-scoping") == 0;
  if (!goaway && !eof && !abrupt && !stall && !reset_scoping)
    return -1;

  if (read_client_hello(fd) != 0)
    return -1;
  if (send_server_settings(fd) != 0)
    return -1;

  uint32_t ids[2] = {0, 0};
  if (stall) {
    if (read_request_ids(fd, ids, 1) != 0)
      return -1;
    drain(fd);
    return 0;
  }
  if (read_request_ids(fd, ids, 2) != 0)
    return -1;

  if (reset_scoping) {
    /* The four-octet RST_STREAM payload is the error code: 2 = INTERNAL_ERROR. The first-arrived
     * stream is reset while the second-arrived stream receives its own 200/`ok` response. */
    static const unsigned char reset_error[] = {0x00, 0x00, 0x00, 0x02};
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char body_ok[] = "ok";
    unsigned char frames[64];
    size_t used = 0;
    if (append_frame(frames, &used, FRAME_RST_STREAM, 0, ids[0],
                     reset_error, sizeof reset_error) != 0)
      return -1;
    if (append_frame(frames, &used, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                     head_ok, sizeof head_ok) != 0)
      return -1;
    if (append_frame(frames, &used, FRAME_DATA, FLAG_END_STREAM, ids[1],
                     body_ok, sizeof body_ok - 1) != 0)
      return -1;
    if (send_once(fd, frames, used) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (goaway) {
    if (send_goaway(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }
  if (eof) {
    /* FIN, not RST: end the write side so the client observes end of input while the peer keeps
     * draining until the client closes the connection. */
    if (shutdown(fd, SHUT_WR) != 0)
      return -1;
    drain(fd);
    return 0;
  }
  /* loss-abrupt: SO_LINGER on/0 makes the close in main send RST instead of FIN. */
  struct linger linger;
  linger.l_onoff = 1;
  linger.l_linger = 0;
  if (setsockopt(fd, SOL_SOCKET, SO_LINGER, &linger, sizeof linger) != 0)
    return -1;
  return 0;
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <mode>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("loss-peer: socket");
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
    perror("loss-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("loss-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("loss-peer: getsockname");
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
      perror("loss-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
