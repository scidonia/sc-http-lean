/*
  A loopback HTTP/2 peer for the outbound lane-release behavior contract.

  Usage: lane-release-peer <mode>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, accepts one connection,
  serves the scripted HTTP/2 byte sequence its mode names, drains the connection until the
  client ends it, and exits. It uses plaintext h2c only, requires no TLS library, and never
  reads an interface other than loopback.

  Modes:
    lane-release-two-responses   read the client preface and SETTINGS, send server SETTINGS,
                                 read the two request HEADERS, then issue one contiguous send()
                                 carrying stream A's complete 200 response with body `first` and
                                 stream B's complete 201 response with body `second`
    lane-release-gated-consumer  the same handshake and single send(), carrying stream A's
                                 complete 200 response with body `parked` and stream C's
                                 complete 201 response with body `released`

  The burst's frame order places the first stream's complete response before the second
  stream's complete response, so the client's read batch deterministically contains both
  responses in that order. HPACK blocks are the static `:status 200` index and a literal
  without indexing for `:status 201`, with no dynamic-table dependence.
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
  FRAME_SETTINGS = 0x4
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

/* Issue one send() for the whole buffer, as the single contiguous write the scenario's
 * deterministic read batch requires. */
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

static int serve_mode(int fd, const char *mode) {
  /* `:status 200` as static index 8, and `:status 201` as a literal without indexing whose
   * name index is 8. */
  static const unsigned char head_ok[] = {0x88};
  static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
  const unsigned char *body_first;
  const unsigned char *body_second;
  size_t first_length;
  size_t second_length;
  if (strcmp(mode, "lane-release-two-responses") == 0) {
    static const unsigned char first[] = "first";
    static const unsigned char second[] = "second";
    body_first = first;
    body_second = second;
    first_length = sizeof first - 1;
    second_length = sizeof second - 1;
  } else if (strcmp(mode, "lane-release-gated-consumer") == 0) {
    static const unsigned char parked[] = "parked";
    static const unsigned char released[] = "released";
    body_first = parked;
    body_second = released;
    first_length = sizeof parked - 1;
    second_length = sizeof released - 1;
  } else {
    return -1;
  }

  if (read_client_hello(fd) != 0)
    return -1;
  if (send_server_settings(fd) != 0)
    return -1;
  uint32_t ids[2] = {0, 0};
  if (read_request_ids(fd, ids, 2) != 0)
    return -1;

  unsigned char burst[128];
  size_t used = 0;
  if (append_frame(burst, &used, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                   head_ok, sizeof head_ok) != 0)
    return -1;
  if (append_frame(burst, &used, FRAME_DATA, FLAG_END_STREAM, ids[0],
                   body_first, first_length) != 0)
    return -1;
  if (append_frame(burst, &used, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                   head_created, sizeof head_created) != 0)
    return -1;
  if (append_frame(burst, &used, FRAME_DATA, FLAG_END_STREAM, ids[1],
                   body_second, second_length) != 0)
    return -1;
  if (send_once(fd, burst, used) != 0)
    return -1;
  drain(fd);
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
    perror("lane-release-peer: socket");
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
    perror("lane-release-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("lane-release-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("lane-release-peer: getsockname");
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
      perror("lane-release-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
