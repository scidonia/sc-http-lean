/*
  A loopback HTTP/2 peer for the outbound pinned-receive behavior contract.

  Usage: outbound-pinned-recv-peer

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>` and flushes, accepts one
  connection, reads the client connection preface and SETTINGS frame, and sends a valid empty
  server SETTINGS frame. It then reads frames until the client closes the connection: when a
  request HEADERS frame arrives it prints `REQ`, sends one complete 200 response (HEADERS, DATA
  `ok` with END_STREAM), and prints `DONE`. A client that closes before sending a request is
  tolerated and the peer exits 0 once the connection ends. The peer uses plaintext h2c only,
  requires no TLS library, reads no clock, and never binds an interface other than loopback.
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
 * frees it. A read that ends the connection reports -1. */
static int read_frame(int fd, unsigned char header[9], unsigned char **payload_out) {
  if (recv_exact(fd, header, 9) != 0)
    return -1;
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  if (length > (16u * 1024u * 1024u))
    return -1;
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

/* Issue one send() for the whole buffer, so the response frames leave as a single contiguous
 * write. */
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

/* Answer the first request HEADERS with one complete 200/`ok` response. The header block is the
 * static-table indexed `:status: 200` field (`0x88`), followed by DATA carrying `ok` with
 * END_STREAM. */
static int send_ok_response(int fd, uint32_t stream_id) {
  static const unsigned char head_ok[] = {0x88};
  static const unsigned char body_ok[] = "ok";
  unsigned char frames[64];
  size_t used = 0;
  if (append_frame(frames, &used, FRAME_HEADERS, FLAG_END_HEADERS, stream_id,
                   head_ok, sizeof head_ok) != 0)
    return -1;
  if (append_frame(frames, &used, FRAME_DATA, FLAG_END_STREAM, stream_id,
                   body_ok, sizeof body_ok - 1) != 0)
    return -1;
  return send_once(fd, frames, used);
}

/* Read frames until the client closes the connection; answer the first request HEADERS once. */
static void serve_frames(int fd) {
  int answered = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return;
    unsigned type = header[3];
    if (type == FRAME_HEADERS && !answered) {
      uint32_t stream_id = frame_stream_id(header);
      printf("REQ\n");
      fflush(stdout);
      int sent = send_ok_response(fd, stream_id);
      printf("DONE\n");
      fflush(stdout);
      answered = 1;
      free(payload);
      if (sent != 0)
        return;
      continue;
    }
    free(payload);
  }
}

/* Drive one accepted connection. Connection-level read or write end is not a setup failure. */
static void serve_connection(int fd) {
  if (read_client_hello(fd) != 0)
    return;
  if (send_server_settings(fd) != 0)
    return;
  serve_frames(fd);
}

int main(int argc, char **argv) {
  if (argc != 1) {
    fprintf(stderr, "usage: %s\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("outbound-pinned-recv-peer: socket");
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
    perror("outbound-pinned-recv-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("outbound-pinned-recv-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("outbound-pinned-recv-peer: getsockname");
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
    perror("outbound-pinned-recv-peer: accept");
    close(listener);
    return 1;
  }
  serve_connection(client);
  close(client);
  close(listener);
  return 0;
}
