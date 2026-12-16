/*
  A loopback HTTP/2 peer for the outbound stream-signal behavior contract.

  Usage: signal-peer <mode>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, accepts one connection,
  serves the scripted HTTP/2 exchange its mode names, and exits. It uses plaintext h2c only,
  requires no TLS library, and never reads an interface other than loopback.

  Modes:
    signal-deadline  read the client preface, SETTINGS and two request HEADERS recording their
                     stream identifiers in arrival order, answer the second-arrived stream with a
                     complete 200 response with body `ok`, then validate on the wire that the
                     first-arrived stream receives exactly one RST_STREAM carrying the CANCEL
                     error code (8) and that no frame resets any other stream, and drain until
                     the client closes
    signal-cancel    the same exchange and validation for the handle-cancel signal

  Any wire violation (a wrong error code, a reset of the wrong stream, an unexpected frame type
  on the first stream, or a reset of any other stream) prints a diagnostic and exits nonzero.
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
  FRAME_SETTINGS = 0x4
};

#define FLAG_END_STREAM 0x1
#define FLAG_END_HEADERS 0x4

/* The CANCEL error code (RFC 9113 section 7). */
#define CANCEL_CODE 8u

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

/* Consume the client preface and its SETTINGS frame. */
static int read_client_hello(int fd) {
  unsigned char preface[24];
  if (recv_exact(fd, preface, sizeof preface) != 0) {
    fprintf(stderr, "signal-peer: reading the client preface failed\n");
    return -1;
  }
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (read_frame(fd, header, &payload) != 0) {
    fprintf(stderr, "signal-peer: reading the client SETTINGS failed\n");
    return -1;
  }
  free(payload);
  if (header[3] != FRAME_SETTINGS) {
    fprintf(stderr, "signal-peer: the client's first frame was type %u, not SETTINGS\n",
            (unsigned)header[3]);
    return -1;
  }
  return 0;
}

/* Read frames until `count` request HEADERS have arrived, recording their stream identifiers in
 * the order the client emitted them. SETTINGS acknowledgements and other control frames between
 * the handshake and the requests are consumed. */
static int read_request_ids(int fd, uint32_t *ids, size_t count) {
  size_t found = 0;
  for (int index = 0; index < 64 && found < count; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      fprintf(stderr, "signal-peer: reading request HEADERS failed after %zu of %zu streams\n",
              found, count);
      return -1;
    }
    unsigned type = header[3];
    if (type == FRAME_HEADERS)
      ids[found++] = frame_stream_id(header);
    free(payload);
  }
  if (found != count) {
    fprintf(stderr, "signal-peer: saw %zu request HEADERS, expected %zu\n", found, count);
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

/* Answer the second-arrived stream with HEADERS 200 (indexed :status 200), then DATA `ok` ending
 * the stream. */
static int send_sibling_response(int fd, uint32_t stream_id) {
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

/* Validate the signaled stream's reset on the wire and drain until the client closes. The
 * first-arrived stream must receive one RST_STREAM whose payload is the CANCEL code (8), no
 * other stream may be reset, and no other frame type may appear on that stream. */
static int validate_signal(int fd, uint32_t first, uint32_t second) {
  int validated = 0;
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      if (validated)
        return 0;
      fprintf(stderr,
              "signal-peer: the client closed before sending RST_STREAM on stream %u\n",
              first);
      return -1;
    }
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    size_t length = frame_length(header);
    if (type == FRAME_RST_STREAM) {
      if (stream_id != first) {
        fprintf(stderr,
                "signal-peer: RST_STREAM on stream %u resets a stream other than the signaled "
                "stream %u (sibling is %u)\n",
                stream_id, first, second);
        free(payload);
        return -1;
      }
      if (validated) {
        fprintf(stderr,
                "signal-peer: a second RST_STREAM arrived on the signaled stream %u\n",
                stream_id);
        free(payload);
        return -1;
      }
      if (length != 4) {
        fprintf(stderr,
                "signal-peer: RST_STREAM on stream %u carried %zu payload octets, expected 4\n",
                stream_id, length);
        free(payload);
        return -1;
      }
      uint32_t code = ((uint32_t)payload[0] << 24) | ((uint32_t)payload[1] << 16) |
                      ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
      if (code != CANCEL_CODE) {
        fprintf(stderr,
                "signal-peer: RST_STREAM on stream %u carried error code %u, expected the "
                "CANCEL code %u\n",
                stream_id, code, CANCEL_CODE);
        free(payload);
        return -1;
      }
      validated = 1;
    } else if (stream_id == first) {
      fprintf(stderr,
              "signal-peer: unexpected frame type %u on the signaled stream %u\n",
              type, first);
      free(payload);
      return -1;
    }
    free(payload);
  }
}

static int serve_mode(int fd, const char *mode) {
  int deadline = strcmp(mode, "signal-deadline") == 0;
  int cancel = strcmp(mode, "signal-cancel") == 0;
  if (!deadline && !cancel) {
    fprintf(stderr, "signal-peer: unknown mode %s\n", mode);
    return -1;
  }

  if (read_client_hello(fd) != 0)
    return -1;
  if (send_server_settings(fd) != 0) {
    fprintf(stderr, "signal-peer: sending the server SETTINGS failed\n");
    return -1;
  }

  uint32_t ids[2] = {0, 0};
  if (read_request_ids(fd, ids, 2) != 0)
    return -1;

  if (send_sibling_response(fd, ids[1]) != 0) {
    fprintf(stderr, "signal-peer: sending the sibling response failed\n");
    return -1;
  }
  return validate_signal(fd, ids[0], ids[1]);
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <mode>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("signal-peer: socket");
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
    perror("signal-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("signal-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("signal-peer: getsockname");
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
      perror("signal-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
