/*
  A loopback HTTP/2 peer for the outbound profile-routing, profile-fanout and profile-close
  behavior contracts.

  Usage: profile-peer <mode>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, accepts one connection,
  serves the scripted HTTP/2 exchange its mode names, and exits. It uses plaintext h2c only,
  requires no TLS library, and never reads an interface other than loopback.

  Modes:
    profile-routing  accept one connection, read the client preface, SETTINGS and the two request
                     HEADERS recording their stream identifiers in arrival order (first = A's
                     subscription, second = B's subscription; distinct odd client streams). Push
                     the scripted interleaved response: A HEADERS 200, B HEADERS 200, A DATA
                     `alpha-one`, B DATA `beta-one`, A DATA `alpha-two`, A DATA `alpha-three` with
                     END_STREAM, B DATA `beta-two` with END_STREAM. Drain until the client closes.
    profile-fanout   accept one connection, read the client preface, SETTINGS and the two request
                     HEADERS recording their stream identifiers in arrival order (first = A's
                     subscription, second = B's subscription; distinct odd client streams). Push
                     the scripted sibling-completion response: A HEADERS 200, B HEADERS 200, A DATA
                     `alpha-one`, B DATA `beta-one`, B DATA `beta-two` with END_STREAM (B's
                     response side completes while A's tail is still unsent), A DATA `alpha-two`,
                     A DATA `alpha-three` with END_STREAM. Drain until the client closes.
    profile-complete accept one connection, read the client preface, SETTINGS and the two request
                     HEADERS recording their stream identifiers in arrival order (first = A's
                     streamed request, second = B's bodyless request; distinct odd client streams).
                     Validate that A's HEADERS carries no END_STREAM and B's carries END_STREAM;
                     read A's request side: one DATA frame `req-alpha` without END_STREAM, then one
                     empty DATA frame carrying the request-side END_STREAM; only after that
                     END_STREAM push B's response HEADERS 200 + DATA `ok` with END_STREAM, then
                     A's response HEADERS 200 without END_STREAM, DATA `resp-alpha-one` without
                     END_STREAM and DATA `resp-alpha-two` with END_STREAM. Drain until the client
                     closes.

  Any wire violation (an invalid or duplicate request stream identifier, a response frame naming a
  stream outside the two recorded ids, a response HEADERS beyond the two heads, a DATA octet or
  order that differs from the script, END_STREAM anywhere other than each stream's final DATA
  frame, an unexpected client frame during the exchange or drain) prints a diagnostic and exits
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
  FRAME_RST_STREAM = 0x3,
  FRAME_SETTINGS = 0x4,
  FRAME_PING = 0x6,
  FRAME_WINDOW_UPDATE = 0x8
};

#define FLAG_END_STREAM 0x1
#define FLAG_END_HEADERS 0x4

/* The per-stream scripted payloads, keyed on the recorded stream slot: 0 = first-arrived (A),
 * 1 = second-arrived (B). Distinct contents and piece counts make contamination byte-decidable. */
static const char *const stream_payloads[2][3] = {
  {"alpha-one", "alpha-two", "alpha-three"},
  {"beta-one", "beta-two", NULL}
};

static const size_t stream_payload_counts[2] = {3, 2};

/* One step of the response push script: the A/B stream slot, whether it is a DATA frame (else a
 * response HEADERS 200), the payload index for DATA, and whether END_STREAM is placed there. */
typedef struct {
  int slot;
  int is_data;
  int payload_index;
  int end_stream;
} Step;

static const Step response_script[7] = {
  {0, 0, -1, 0},
  {1, 0, -1, 0},
  {0, 1, 0, 0},
  {1, 1, 0, 0},
  {0, 1, 1, 0},
  {0, 1, 2, 1},
  {1, 1, 1, 1}
};

/* The fan-out push script: B's END_STREAM (`beta-two`) precedes A's remaining DATA, so the sibling
 * response side completes on the wire while A's consumer is parked on its first delivery. */
static const Step fanout_script[7] = {
  {0, 0, -1, 0},
  {1, 0, -1, 0},
  {0, 1, 0, 0},
  {1, 1, 0, 0},
  {1, 1, 1, 1},
  {0, 1, 1, 0},
  {0, 1, 2, 1}
};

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

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* The payload length a frame header declares. */
static size_t frame_length(const unsigned char header[9]) {
  return ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
}

/* Consume the client preface and its SETTINGS frame. */
static int read_client_hello(int fd) {
  unsigned char preface[24];
  if (recv_exact(fd, preface, sizeof preface) != 0) {
    fprintf(stderr, "profile-peer: reading the client preface failed\n");
    return -1;
  }
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (read_frame(fd, header, &payload) != 0) {
    fprintf(stderr, "profile-peer: reading the client SETTINGS failed\n");
    return -1;
  }
  free(payload);
  if (header[3] != FRAME_SETTINGS) {
    fprintf(stderr, "profile-peer: the client's first frame was type %u, not SETTINGS\n",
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

/* Read frames until `count` request HEADERS have arrived, recording their stream identifiers in
 * arrival order, and their flags when `flags` is not null. SETTINGS acknowledgements, PING and
 * WINDOW_UPDATE frames between the handshake and the requests are consumed; any other frame, an
 * even/zero stream id, or a duplicate request stream is a violation. */
static int read_request_headers(int fd, uint32_t *ids, unsigned *flags, size_t count) {
  size_t found = 0;
  for (int index = 0; index < 64 && found < count; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      fprintf(stderr, "profile-peer: reading request HEADERS failed after %zu of %zu streams\n",
              found, count);
      return -1;
    }
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    if (type == FRAME_HEADERS) {
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        fprintf(stderr, "profile-peer: request HEADERS named even or zero client stream %u\n",
                stream_id);
        free(payload);
        return -1;
      }
      for (size_t prior = 0; prior < found; prior++) {
        if (ids[prior] == stream_id) {
          fprintf(stderr, "profile-peer: a second request HEADERS arrived on stream %u\n",
                  stream_id);
          free(payload);
          return -1;
        }
      }
      if (flags != NULL)
        flags[found] = header[4];
      ids[found++] = stream_id;
    } else if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      /* handshake acknowledgement and connection control are consumed */
    } else {
      fprintf(stderr,
              "profile-peer: unexpected frame type %u on stream %u before both request HEADERS\n",
              type, stream_id);
      free(payload);
      return -1;
    }
    free(payload);
  }
  if (found != count) {
    fprintf(stderr, "profile-peer: saw %zu request HEADERS, expected %zu\n", found, count);
    return -1;
  }
  return 0;
}

/* Validate the scripted push against the two recorded stream ids and the payload table, then send
 * every response frame in one contiguous write. Every response frame's stream id must be one of
 * the recorded ids; the DATA sequence must match the script in stream, order and payload octets;
 * END_STREAM appears only on each stream's final DATA frame; the only HEADERS are the two response
 * heads. When `require_sibling_first` is set, the script must place the sibling's END_STREAM before
 * the first stream's remaining DATA. */
static int send_scripted_response(int fd, const uint32_t ids[2], const Step *script,
                                  size_t script_length, int require_sibling_first) {
  if (ids[0] == 0 || ids[1] == 0 || (ids[0] & 1u) == 0 || (ids[1] & 1u) == 0 ||
      ids[0] == ids[1]) {
    fprintf(stderr,
            "profile-peer: the two request streams are not distinct nonzero odd client streams "
            "(A=%u, B=%u)\n",
            ids[0], ids[1]);
    return -1;
  }
  static const unsigned char head_ok[] = {0x88};
  unsigned char frames[256];
  size_t used = 0;
  size_t header_count = 0;
  size_t next_data[2] = {0, 0};
  int headers_seen[2] = {0, 0};
  int ended[2] = {0, 0};
  if (require_sibling_first) {
    size_t sibling_end = SIZE_MAX;
    size_t remaining_tail = SIZE_MAX;
    for (size_t index = 0; index < script_length; index++) {
      const Step *step = &script[index];
      if (!step->is_data)
        continue;
      if (step->slot == 1 && step->end_stream != 0 && sibling_end == SIZE_MAX)
        sibling_end = index;
      if (step->slot == 0 && step->payload_index >= 1 && remaining_tail == SIZE_MAX)
        remaining_tail = index;
    }
    if (sibling_end == SIZE_MAX || remaining_tail == SIZE_MAX || sibling_end >= remaining_tail) {
      fprintf(stderr,
              "profile-peer: the fan-out script does not place the sibling's END_STREAM before the "
              "first stream's remaining DATA\n");
      return -1;
    }
  }
  for (size_t index = 0; index < script_length; index++) {
    const Step *step = &script[index];
    if (step->slot < 0 || step->slot > 1) {
      fprintf(stderr, "profile-peer: response script step %zu names invalid stream slot %d\n",
              index, step->slot);
      return -1;
    }
    uint32_t stream_id = ids[step->slot];
    if (!(stream_id == ids[0] || stream_id == ids[1])) {
      fprintf(stderr, "profile-peer: response frame named stream %u outside the recorded ids\n",
              stream_id);
      return -1;
    }
    if (!step->is_data) {
      if (step->payload_index != -1 || step->end_stream != 0 || headers_seen[step->slot] ||
          ended[step->slot]) {
        fprintf(stderr, "profile-peer: response script step %zu has invalid HEADERS placement\n",
                index);
        return -1;
      }
      if (append_frame(frames, &used, FRAME_HEADERS, FLAG_END_HEADERS, stream_id, head_ok,
                       sizeof head_ok) != 0) {
        fprintf(stderr, "profile-peer: building the response HEADERS buffer failed\n");
        return -1;
      }
      headers_seen[step->slot] = 1;
      header_count++;
    } else {
      if (!headers_seen[step->slot] || ended[step->slot]) {
        fprintf(stderr,
                "profile-peer: response script step %zu places DATA before its head or after "
                "END_STREAM on stream %u\n",
                index, stream_id);
        return -1;
      }
      if (step->payload_index < 0 || (size_t)step->payload_index != next_data[step->slot] ||
          (size_t)step->payload_index >= stream_payload_counts[step->slot]) {
        fprintf(stderr,
                "profile-peer: response script step %zu has DATA index %d out of the stream's "
                "scripted order\n",
                index, step->payload_index);
        return -1;
      }
      size_t last = ((size_t)step->payload_index + 1) == stream_payload_counts[step->slot];
      if ((step->end_stream != 0) != last) {
        fprintf(stderr,
                "profile-peer: response script step %zu places END_STREAM on stream %u where the "
                "script does not\n",
                index, stream_id);
        return -1;
      }
      const char *payload = stream_payloads[step->slot][step->payload_index];
      size_t length = strlen(payload);
      unsigned flags = step->end_stream ? FLAG_END_STREAM : 0;
      if (append_frame(frames, &used, FRAME_DATA, flags, stream_id,
                       (const unsigned char *)payload, length) != 0) {
        fprintf(stderr, "profile-peer: building the response DATA buffer failed\n");
        return -1;
      }
      next_data[step->slot]++;
      if (step->end_stream)
        ended[step->slot] = 1;
    }
  }
  if (header_count != 2 || next_data[0] != stream_payload_counts[0] ||
      next_data[1] != stream_payload_counts[1] || !ended[0] || !ended[1]) {
    fprintf(stderr,
            "profile-peer: the response script did not emit exactly two response heads and every "
            "payload with END_STREAM on each stream's final frame\n");
    return -1;
  }
  if (send_once(fd, frames, used) != 0) {
    fprintf(stderr, "profile-peer: sending the scripted response frames failed\n");
    return -1;
  }
  return 0;
}

/* Drain until the client closes, rejecting any reset, request DATA, or request HEADERS after the
 * exchange, or any other unexpected stream frame. */
static int drain_after_response(int fd, const uint32_t ids[2]) {
  for (;;) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return 0;
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      free(payload);
      continue;
    }
    if (type == FRAME_RST_STREAM) {
      fprintf(stderr,
              "profile-peer: unexpected RST_STREAM on stream %u after the scripted response "
              "(A=%u, B=%u)\n",
              stream_id, ids[0], ids[1]);
      free(payload);
      return -1;
    }
    if (type == FRAME_DATA) {
      fprintf(stderr,
              "profile-peer: unexpected client DATA on stream %u after the scripted response "
              "(A=%u, B=%u)\n",
              stream_id, ids[0], ids[1]);
      free(payload);
      return -1;
    }
    if (type == FRAME_HEADERS) {
      fprintf(stderr,
              "profile-peer: unexpected client HEADERS on stream %u after the scripted response "
              "(A=%u, B=%u)\n",
              stream_id, ids[0], ids[1]);
      free(payload);
      return -1;
    }
    fprintf(stderr, "profile-peer: unexpected client frame type %u on stream %u while draining\n",
            type, stream_id);
    free(payload);
    return -1;
  }
}

/* Serve the profile-close exchange: A's streamed request HEADERS carries no END_STREAM and B's
 * bodyless request HEADERS carries END_STREAM; A's request side sends one DATA frame `req-alpha`
 * without END_STREAM and then one empty DATA frame carrying the request-side END_STREAM. The peer
 * serves the scripted responses only after that END_STREAM arrives: B's 200/`ok` with END_STREAM,
 * then A's 200 head, DATA `resp-alpha-one` without END_STREAM, and DATA `resp-alpha-two` with
 * END_STREAM. */
static int serve_profile_complete(int fd) {
  if (read_client_hello(fd) != 0)
    return -1;
  if (send_server_settings(fd) != 0) {
    fprintf(stderr, "profile-peer: sending the server SETTINGS failed\n");
    return -1;
  }
  uint32_t ids[2] = {0, 0};
  unsigned header_flags[2] = {0, 0};
  if (read_request_headers(fd, ids, header_flags, 2) != 0)
    return -1;
  if (ids[0] == 0 || ids[1] == 0 || (ids[0] & 1u) == 0 || (ids[1] & 1u) == 0 ||
      ids[0] == ids[1]) {
    fprintf(stderr,
            "profile-peer: the two request streams are not distinct nonzero odd client streams "
            "(A=%u, B=%u)\n",
            ids[0], ids[1]);
    return -1;
  }
  if ((header_flags[0] & FLAG_END_STREAM) != 0) {
    fprintf(stderr,
            "profile-peer: A's request HEADERS on stream %u carried END_STREAM, expected the "
            "streamed request side open\n",
            ids[0]);
    return -1;
  }
  if ((header_flags[1] & FLAG_END_STREAM) == 0) {
    fprintf(stderr,
            "profile-peer: B's request HEADERS on stream %u lacked END_STREAM for the bodyless "
            "request\n",
            ids[1]);
    return -1;
  }

  int saw_piece = 0;
  int saw_end = 0;
  for (int index = 0; index < 64 && !saw_end; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0) {
      fprintf(stderr, "profile-peer: reading A's request body failed after piece=%d end=%d\n",
              saw_piece, saw_end);
      return -1;
    }
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream_id = frame_stream_id(header);
    size_t length = frame_length(header);
    if (type == FRAME_SETTINGS || type == FRAME_PING || type == FRAME_WINDOW_UPDATE) {
      if (stream_id != 0 && stream_id != ids[0] && stream_id != ids[1]) {
        fprintf(stderr,
                "profile-peer: connection control frame type %u arrived on stream %u outside "
                "the recorded ids (A=%u, B=%u)\n",
                type, stream_id, ids[0], ids[1]);
        free(payload);
        return -1;
      }
      free(payload);
      continue;
    }
    if (stream_id != ids[0] && stream_id != ids[1]) {
      fprintf(stderr, "profile-peer: frame type %u arrived on stream %u outside the recorded ids "
                      "(A=%u, B=%u)\n",
              type, stream_id, ids[0], ids[1]);
      free(payload);
      return -1;
    }
    if (stream_id == ids[1]) {
      fprintf(stderr,
              "profile-peer: unexpected frame type %u on the bodyless stream %u before the "
              "response (no request DATA or other stream frame expected)\n",
              type, stream_id);
      free(payload);
      return -1;
    }
    if (type == FRAME_RST_STREAM) {
      fprintf(stderr, "profile-peer: unexpected RST_STREAM on stream %u before the response\n",
              stream_id);
      free(payload);
      return -1;
    }
    if (type != FRAME_DATA) {
      fprintf(stderr,
              "profile-peer: unexpected frame type %u on stream %u while reading A's request "
              "side\n",
              type, stream_id);
      free(payload);
      return -1;
    }
    if (!saw_piece) {
      static const char piece[] = "req-alpha";
      if (length == sizeof piece - 1 && memcmp(payload, piece, sizeof piece - 1) == 0 &&
          (flags & FLAG_END_STREAM) == 0) {
        saw_piece = 1;
      } else {
        fprintf(stderr,
                "profile-peer: the first request DATA frame on stream %u was not `req-alpha` "
                "without END_STREAM (length=%zu flags=%u)\n",
                stream_id, length, flags);
        free(payload);
        return -1;
      }
    } else {
      if (length == 0 && (flags & FLAG_END_STREAM) != 0) {
        saw_end = 1;
      } else {
        fprintf(stderr,
                "profile-peer: the frame after `req-alpha` on stream %u did not carry the "
                "request-side END_STREAM as an empty DATA frame (length=%zu flags=%u)\n",
                stream_id, length, flags);
        free(payload);
        return -1;
      }
    }
    free(payload);
  }
  if (!saw_piece || !saw_end) {
    fprintf(stderr, "profile-peer: A's request side did not carry `req-alpha` followed by exactly "
                    "one request-side END_STREAM (piece=%d end=%d)\n",
            saw_piece, saw_end);
    return -1;
  }

  static const unsigned char head_ok[] = {0x88};
  static const unsigned char body_ok[] = "ok";
  static const unsigned char body_one[] = "resp-alpha-one";
  static const unsigned char body_two[] = "resp-alpha-two";
  unsigned char frames[128];
  size_t used = 0;
  if (append_frame(frames, &used, FRAME_HEADERS, FLAG_END_HEADERS, ids[1], head_ok,
                   sizeof head_ok) != 0 ||
      append_frame(frames, &used, FRAME_DATA, FLAG_END_STREAM, ids[1], body_ok,
                   sizeof body_ok - 1) != 0 ||
      append_frame(frames, &used, FRAME_HEADERS, FLAG_END_HEADERS, ids[0], head_ok,
                   sizeof head_ok) != 0 ||
      append_frame(frames, &used, FRAME_DATA, 0, ids[0], body_one,
                   sizeof body_one - 1) != 0 ||
      append_frame(frames, &used, FRAME_DATA, FLAG_END_STREAM, ids[0], body_two,
                   sizeof body_two - 1) != 0) {
    fprintf(stderr, "profile-peer: building the scripted profile-close response failed\n");
    return -1;
  }
  if (send_once(fd, frames, used) != 0) {
    fprintf(stderr, "profile-peer: sending the scripted profile-close response failed\n");
    return -1;
  }
  return drain_after_response(fd, ids);
}

static int serve_mode(int fd, const char *mode) {
  if (strcmp(mode, "profile-complete") == 0)
    return serve_profile_complete(fd);
  const Step *script;
  size_t script_length;
  int require_sibling_first;
  if (strcmp(mode, "profile-routing") == 0) {
    script = response_script;
    script_length = sizeof response_script / sizeof response_script[0];
    require_sibling_first = 0;
  } else if (strcmp(mode, "profile-fanout") == 0) {
    script = fanout_script;
    script_length = sizeof fanout_script / sizeof fanout_script[0];
    require_sibling_first = 1;
  } else {
    fprintf(stderr, "profile-peer: unknown mode %s\n", mode);
    return -1;
  }

  if (read_client_hello(fd) != 0)
    return -1;
  if (send_server_settings(fd) != 0) {
    fprintf(stderr, "profile-peer: sending the server SETTINGS failed\n");
    return -1;
  }

  uint32_t ids[2] = {0, 0};
  if (read_request_headers(fd, ids, NULL, 2) != 0)
    return -1;
  if (send_scripted_response(fd, ids, script, script_length, require_sibling_first) != 0)
    return -1;
  return drain_after_response(fd, ids);
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <mode>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("profile-peer: socket");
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
    perror("profile-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("profile-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("profile-peer: getsockname");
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
      perror("profile-peer: accept");
      close(listener);
      return 1;
    }
  }
  int result = serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
