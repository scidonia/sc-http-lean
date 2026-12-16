/*
  A loopback HTTP/2 peer for the outbound duplex-body behavior contract.

  Usage: duplex-peer <mode>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, accepts one connection,
  serves the scripted HTTP/2 exchange its mode names, and exits. It uses plaintext h2c only,
  requires no TLS library, and never reads an interface other than loopback.

  Modes:
    duplex-interleave  accept one connection, read the client preface, SETTINGS and two request
                       HEADERS recording their stream identifiers in arrival order (first =
                       duplex stream A whose request body streams, second = plain stream B).
                       Answer B with a complete 200 response with body `ok`. Read A's first
                       request DATA frame, then send A's response HEADERS (200) and DATA `early`
                       without END_STREAM. Keep reading A's request DATA until END_STREAM,
                       requiring a non-empty request DATA frame after the response DATA (the
                       wire interleave evidence), then send A's final response DATA `late` with
                       END_STREAM and drain until the client closes.

  Any wire violation (an invalid stream identifier, a request HEADERS for A carrying END_STREAM,
  request DATA before the response DATA ending the stream, a missing post-response request DATA
  frame, or an unexpected frame type/reset/data after END_STREAM) prints a diagnostic and exits
  nonzero.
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

/* The payload length a frame header declares. */
static size_t frame_length(const unsigned char header[9]) {
  return ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
}

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* Check a frame type's stream-identifier rule. */
static int validate_frame_stream_id(unsigned type, uint32_t stream_id) {
  switch (type) {
  case FRAME_DATA:
  case FRAME_HEADERS:
  case FRAME_PRIORITY:
  case FRAME_RST_STREAM:
  case FRAME_PUSH_PROMISE:
  case FRAME_CONTINUATION:
    if (stream_id == 0) {
      fprintf(stderr, "duplex-peer: frame type %u named stream 0\n", type);
      return -1;
    }
    return 0;
  case FRAME_SETTINGS:
  case FRAME_GOAWAY:
  case FRAME_PING:
    if (stream_id != 0) {
      fprintf(stderr, "duplex-peer: connection frame type %u named stream %u\n", type,
              stream_id);
      return -1;
    }
    return 0;
  case FRAME_WINDOW_UPDATE:
    return 0;
  default:
    return 0;
  }
}

/* Consume the client preface and its SETTINGS frame. */
static int read_client_hello(int fd) {
  unsigned char preface[24];
  if (recv_exact(fd, preface, sizeof preface) != 0) {
    fprintf(stderr, "duplex-peer: reading the client preface failed\n");
    return -1;
  }
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (read_frame(fd, header, &payload) != 0) {
    fprintf(stderr, "duplex-peer: reading the client SETTINGS failed\n");
    return -1;
  }
  free(payload);
  if (header[3] != FRAME_SETTINGS) {
    fprintf(stderr, "duplex-peer: the client's first frame was type %u, not SETTINGS\n",
            (unsigned)header[3]);
    return -1;
  }
  return 0;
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

/* Read frames until `count` request HEADERS have arrived, recording their stream identifiers and
 * flags in arrival order. SETTINGS acknowledgements, PING and WINDOW_UPDATE frames between the
 * handshake and the requests are consumed; any other frame is a violation. */
static int read_request_headers(int fd, uint32_t *ids, unsigned *flags, size_t count) {
  size_t found = 0;
  for (int index = 0; index < 64 && found < count; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      fprintf(stderr, "duplex-peer: reading request HEADERS failed after %zu of %zu streams\n",
              found, count);
      return -1;
    }
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    if (validate_frame_stream_id(type, stream_id) != 0) {
      free(payload);
      return -1;
    }
    if (type == FRAME_HEADERS) {
      if ((stream_id & 1u) == 0) {
        fprintf(stderr, "duplex-peer: request HEADERS named even or zero client stream %u\n",
                stream_id);
        free(payload);
        return -1;
      }
      for (size_t prior = 0; prior < found; prior++) {
        if (ids[prior] == stream_id) {
          fprintf(stderr, "duplex-peer: a second request HEADERS arrived on stream %u\n",
                  stream_id);
          free(payload);
          return -1;
        }
      }
      ids[found] = stream_id;
      flags[found] = header[4];
      found++;
    } else if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      /* handshake acknowledgement and connection control are consumed */
    } else {
      fprintf(stderr,
              "duplex-peer: unexpected frame type %u on stream %u before both request HEADERS\n",
              type, stream_id);
      free(payload);
      return -1;
    }
    free(payload);
  }
  if (found != count) {
    fprintf(stderr, "duplex-peer: saw %zu request HEADERS, expected %zu\n", found, count);
    return -1;
  }
  return 0;
}

/* Send response HEADERS 200 (indexed :status 200) followed by one DATA frame. */
static int send_headers_and_data(int fd, uint32_t stream_id, const unsigned char *body,
                                 size_t body_length, int end_stream) {
  static const unsigned char head_ok[] = {0x88};
  unsigned char frames[512];
  size_t used = 0;
  if (append_frame(frames, &used, FRAME_HEADERS, FLAG_END_HEADERS, stream_id,
                   head_ok, sizeof head_ok) != 0)
    return -1;
  if (append_frame(frames, &used, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0, stream_id,
                   body, body_length) != 0)
    return -1;
  return send_once(fd, frames, used);
}

/* Send one response DATA frame. */
static int send_data(int fd, uint32_t stream_id, const unsigned char *body, size_t body_length,
                     int end_stream) {
  unsigned char frames[256];
  size_t used = 0;
  if (append_frame(frames, &used, FRAME_DATA, end_stream ? FLAG_END_STREAM : 0, stream_id,
                   body, body_length) != 0)
    return -1;
  return send_once(fd, frames, used);
}

/* Read A's first request DATA frame before answering it. A's request must not carry END_STREAM
 * on its first DATA frame, and the frame must carry a non-empty request payload. */
static int read_first_request_data(int fd, uint32_t stream_a, uint32_t stream_b) {
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      fprintf(stderr,
              "duplex-peer: the client closed before the first request DATA on stream %u\n",
              stream_a);
      return -1;
    }
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    size_t length = frame_length(header);
    if (validate_frame_stream_id(type, stream_id) != 0) {
      free(payload);
      return -1;
    }
    if (type == FRAME_DATA) {
      if (stream_id != stream_a) {
        fprintf(stderr,
                "duplex-peer: DATA on stream %u before the duplex stream %u began its body "
                "(sibling is %u)\n",
                stream_id, stream_a, stream_b);
        free(payload);
        return -1;
      }
      if ((header[4] & FLAG_END_STREAM) != 0) {
        fprintf(stderr,
                "duplex-peer: stream %u ended its request before the response DATA could "
                "interleave\n",
                stream_a);
        free(payload);
        return -1;
      }
      if (length == 0) {
        fprintf(stderr,
                "duplex-peer: the first request DATA on stream %u carried no payload\n",
                stream_a);
        free(payload);
        return -1;
      }
      free(payload);
      return 0;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      free(payload);
      continue;
    }
    fprintf(stderr, "duplex-peer: unexpected frame type %u on stream %u before request DATA\n",
            type, stream_id);
    free(payload);
    return -1;
  }
}

/* Keep reading A's request DATA until END_STREAM, requiring a non-empty request DATA frame after
 * the peer sent its response DATA (the interleave evidence). */
static int read_request_until_end(int fd, uint32_t stream_a, uint32_t stream_b) {
  int saw_request_data_after_response = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      fprintf(stderr,
              "duplex-peer: the client closed before END_STREAM on duplex stream %u\n",
              stream_a);
      return -1;
    }
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    size_t length = frame_length(header);
    if (validate_frame_stream_id(type, stream_id) != 0) {
      free(payload);
      return -1;
    }
    if (type == FRAME_DATA) {
      if (stream_id != stream_a) {
        fprintf(stderr, "duplex-peer: request DATA on stream %u, expected duplex stream %u "
                        "(sibling is %u)\n",
                stream_id, stream_a, stream_b);
        free(payload);
        return -1;
      }
      if (length > 0)
        saw_request_data_after_response = 1;
      if ((header[4] & FLAG_END_STREAM) != 0) {
        if (!saw_request_data_after_response) {
          fprintf(stderr,
                  "duplex-peer: no request DATA arrived after the response DATA on stream %u\n",
                  stream_a);
          free(payload);
          return -1;
        }
        free(payload);
        return 0;
      }
    } else if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      /* control and flow-control acknowledgements are consumed */
    } else if (type == FRAME_RST_STREAM) {
      fprintf(stderr, "duplex-peer: unexpected RST_STREAM on stream %u on duplex stream %u\n",
              stream_id, stream_a);
      free(payload);
      return -1;
    } else if (type == FRAME_HEADERS) {
      fprintf(stderr, "duplex-peer: unexpected HEADERS on stream %u on duplex stream %u\n",
              stream_id, stream_a);
      free(payload);
      return -1;
    } else {
      fprintf(stderr, "duplex-peer: unexpected frame type %u on stream %u while reading request "
                      "DATA\n",
              type, stream_id);
      free(payload);
      return -1;
    }
    free(payload);
  }
}

/* Drain until the client closes, rejecting any reset, request DATA after END_STREAM, or other
 * unexpected stream frame. */
static int drain_after_response(int fd, uint32_t stream_a, uint32_t stream_b) {
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return 0;
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    if (validate_frame_stream_id(type, stream_id) != 0) {
      free(payload);
      return -1;
    }
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      fprintf(stderr, "duplex-peer: unexpected RST_STREAM on stream %u after the response "
                      "END_STREAM (duplex %u, sibling %u)\n",
              stream_id, stream_a, stream_b);
      free(payload);
      return -1;
    }
    if (type == FRAME_DATA) {
      fprintf(stderr, "duplex-peer: unexpected client DATA on stream %u after the request "
                      "END_STREAM (duplex %u)\n",
              stream_id, stream_a);
      free(payload);
      return -1;
    }
    if (type == FRAME_HEADERS) {
      fprintf(stderr, "duplex-peer: unexpected client HEADERS on stream %u after the request "
                      "END_STREAM (duplex %u)\n",
              stream_id, stream_a);
      free(payload);
      return -1;
    }
    fprintf(stderr, "duplex-peer: unexpected client frame type %u on stream %u while draining\n",
            type, stream_id);
    free(payload);
    return -1;
  }
}

static int serve_mode(int fd, const char *mode) {
  if (strcmp(mode, "duplex-interleave") != 0) {
    fprintf(stderr, "duplex-peer: unknown mode %s\n", mode);
    return -1;
  }

  if (read_client_hello(fd) != 0)
    return -1;
  if (send_server_settings(fd) != 0) {
    fprintf(stderr, "duplex-peer: sending the server SETTINGS failed\n");
    return -1;
  }

  uint32_t ids[2] = {0, 0};
  unsigned header_flags[2] = {0, 0};
  if (read_request_headers(fd, ids, header_flags, 2) != 0)
    return -1;
  if ((header_flags[0] & FLAG_END_STREAM) != 0) {
    fprintf(stderr,
            "duplex-peer: request HEADERS for duplex stream %u carried END_STREAM\n",
            ids[0]);
    return -1;
  }

  static const unsigned char body_ok[] = "ok";
  static const unsigned char body_early[] = "early";
  static const unsigned char body_late[] = "late";

  if (send_headers_and_data(fd, ids[1], body_ok, sizeof body_ok - 1, 1) != 0) {
    fprintf(stderr, "duplex-peer: sending the sibling response failed\n");
    return -1;
  }
  if (read_first_request_data(fd, ids[0], ids[1]) != 0)
    return -1;
  if (send_headers_and_data(fd, ids[0], body_early, sizeof body_early - 1, 0) != 0) {
    fprintf(stderr, "duplex-peer: sending the early response DATA failed\n");
    return -1;
  }
  if (read_request_until_end(fd, ids[0], ids[1]) != 0)
    return -1;
  if (send_data(fd, ids[0], body_late, sizeof body_late - 1, 1) != 0) {
    fprintf(stderr, "duplex-peer: sending the final response DATA failed\n");
    return -1;
  }
  return drain_after_response(fd, ids[0], ids[1]);
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <mode>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("duplex-peer: socket");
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
    perror("duplex-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("duplex-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("duplex-peer: getsockname");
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
      perror("duplex-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
