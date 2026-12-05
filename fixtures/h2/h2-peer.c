/*
 * The tracked loopback HTTP/2 fixture peer for the one-stream exchange cases.
 *
 * Usage: h2-peer <mode>
 *
 * The peer binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection,
 * serves the scripted HTTP/2 byte sequence its mode names, and exits. The mode is an argument
 * rather than a property of the request, so a case can assert the request the caller emitted
 * independently of the response the peer scripts.
 *
 * Modes:
 *   healthy                  server SETTINGS, then a 200 HEADERS and DATA response
 *   response-fields          the same, with an obs-text header value, a body, and a trailer
 *   malformed-padded-data    server SETTINGS, then a PADDED DATA frame with an empty payload
 *   unexpected-settings-ack  a SETTINGS acknowledgement as the first server frame, then a
 *                            complete valid response
 *   forbidden-enable-push    initial SETTINGS carrying ENABLE_PUSH, then a complete response
 *   reset-then-response      RST_STREAM for stream 1 with code 8, then a complete response
 *   invalid-hpack-zero-index HEADERS whose block is the single indexed index zero octet
 *   ordered-dynamic-table    insert `x-ordered` incrementally, then reference dynamic index 62
 *   goaway                   GOAWAY with error code 8 and last-stream identifier 1
 *   interleaved-ping         a fragmented 200 head, a valid PING, then the CONTINUATION
 *
 * Every connection is served on the calling thread: each case starts one peer instance, runs
 * one exchange, and stops it. The peer never reads a public network interface.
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
  FRAME_PING = 0x6,
  FRAME_GOAWAY = 0x7,
  FRAME_CONTINUATION = 0x9
};

#define FLAG_END_STREAM 0x1
#define FLAG_ACK 0x1
#define FLAG_END_HEADERS 0x4
#define FLAG_PADDED 0x8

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

/* Write one frame: the 24-bit payload length, type, flags, the 31-bit stream identifier, then
 * the payload octets. */
static int send_frame(int fd, unsigned type, unsigned flags, uint32_t stream_id,
                      const unsigned char *payload, size_t length) {
  if (length > 0xffffffu)
    return -1;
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
  if (send_all(fd, header, sizeof header) != 0)
    return -1;
  if (length > 0 && send_all(fd, payload, length) != 0)
    return -1;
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

/* Read frames until the request HEADERS on stream 1 arrives. */
static int await_request(int fd) {
  for (int index = 0; index < 16; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    free(payload);
    if (type == FRAME_HEADERS)
      return 0;
  }
  return -1;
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

static int send_server_settings(int fd, int enable_push) {
  static const unsigned char push_on[] = {0x00, 0x02, 0x00, 0x00, 0x00, 0x01};
  if (enable_push)
    return send_frame(fd, FRAME_SETTINGS, 0, 0, push_on, sizeof push_on);
  return send_frame(fd, FRAME_SETTINGS, 0, 0, NULL, 0);
}

static int send_ack(int fd) {
  return send_frame(fd, FRAME_SETTINGS, FLAG_ACK, 0, NULL, 0);
}

/* A complete valid response: `:status 200` followed by a body that ends the stream. */
static int send_valid_response(int fd) {
  static const unsigned char status_ok[] = {0x88};
  if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, status_ok, sizeof status_ok) != 0)
    return -1;
  return send_frame(fd, FRAME_DATA, FLAG_END_STREAM, 1,
                    (const unsigned char *)"ok", 2);
}

static int serve_mode(int fd, const char *mode) {
  if (read_client_hello(fd) != 0)
    return -1;

  if (strcmp(mode, "unexpected-settings-ack") == 0) {
    if (send_ack(fd) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "forbidden-enable-push") == 0) {
    if (send_server_settings(fd, 1) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "malformed-padded-data") == 0) {
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_PADDED, 1, NULL, 0) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  /* Every remaining mode sends its SETTINGS and waits for the request. */
  if (send_server_settings(fd, 0) != 0)
    return -1;
  if (await_request(fd) != 0)
    return -1;

  if (strcmp(mode, "healthy") == 0) {
    if (send_valid_response(fd) != 0)
      return -1;
  } else if (strcmp(mode, "response-fields") == 0) {
    /* `:status 200`, then `x-octet` with the raw obs-text octet 0x80. */
    static const unsigned char head[] = {
      0x88,
      0x00, 0x07, 'x', '-', 'o', 'c', 't', 'e', 't', 0x01, 0x80
    };
    /* `x-tail: done` in the trailing block, ending the stream. */
    static const unsigned char tail[] = {
      0x00, 0x06, 'x', '-', 't', 'a', 'i', 'l', 0x04, 'd', 'o', 'n', 'e'
    };
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, head, sizeof head) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, 0, 1,
                   (const unsigned char *)"hello", 5) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS,
                   FLAG_END_HEADERS | FLAG_END_STREAM, 1,
                   tail, sizeof tail) != 0)
      return -1;
  } else if (strcmp(mode, "reset-then-response") == 0) {
    static const unsigned char reset[] = {0x00, 0x00, 0x00, 0x08};
    if (send_frame(fd, FRAME_RST_STREAM, 0, 1, reset, sizeof reset) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
  } else if (strcmp(mode, "invalid-hpack-zero-index") == 0) {
    static const unsigned char block[] = {0x80};
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1,
                   block, sizeof block) != 0)
      return -1;
  } else if (strcmp(mode, "ordered-dynamic-table") == 0) {
    /* `:status 200`, then `x-ordered: first` added to the dynamic table. */
    static const unsigned char head[] = {
      0x88,
      0x40, 0x09, 'x', '-', 'o', 'r', 'd', 'e', 'r', 'e', 'd',
      0x05, 'f', 'i', 'r', 's', 't'
    };
    /* Dynamic index 62: the newest entry, which is `x-ordered: first`. */
    static const unsigned char tail[] = {0xbe};
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, head, sizeof head) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS,
                   FLAG_END_HEADERS | FLAG_END_STREAM, 1,
                   tail, sizeof tail) != 0)
      return -1;
  } else if (strcmp(mode, "goaway") == 0) {
    static const unsigned char payload[] = {
      0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x08
    };
    if (send_frame(fd, FRAME_GOAWAY, 0, 0, payload, sizeof payload) != 0)
      return -1;
  } else if (strcmp(mode, "interleaved-ping") == 0) {
    /* `:status 200` with END_STREAM set and END_HEADERS clear, so the header block is still
     * open. A valid non-ACK PING follows on stream 0, then the empty CONTINUATION that would
     * end the block; the peer does not wait for the client's PING acknowledgement. */
    static const unsigned char head[] = {0x88};
    static const unsigned char ping_payload[] = {
      'c', '1', '5', '-', 'p', 'i', 'n', 'g'
    };
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_STREAM, 1, head, sizeof head) != 0)
      return -1;
    if (send_frame(fd, FRAME_PING, 0, 0, ping_payload, sizeof ping_payload) != 0)
      return -1;
    if (send_frame(fd, FRAME_CONTINUATION, FLAG_END_HEADERS, 1, NULL, 0) != 0)
      return -1;
  } else {
    return -1;
  }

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
    perror("h2-peer: socket");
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
    perror("h2-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("h2-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("h2-peer: getsockname");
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
      perror("h2-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
