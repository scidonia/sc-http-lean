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
 *   two-stream-interleaved   two request HEADERS, then interleaved 200 and 201 responses whose
 *                            DATA frames alternate between the two streams
 *   two-stream-cancel        two request HEADERS and the first stream's 200 head, then wait for
 *                            the client's RST_STREAM for that stream; a late HEADERS block on it
 *                            inserts a dynamic-table entry that the second stream's 201 head
 *                            references before its END_STREAM DATA
 *   two-stream-deadline      two request HEADERS, a 200 and a 201 head, then wait for the
 *                            client's deadline RST_STREAM for the first stream; finish the second
 *                            stream after a late DATA frame for the reset stream
 *   two-stream-goaway        two request HEADERS, then GOAWAY with error code 11 and last-stream
 *                            identifier 1 while both streams are still active
 *   two-stream-reset         two request HEADERS, then RST_STREAM for the first stream with code
 *                            7, followed by a complete 201 response on the second stream
 *   mux-single               one request HEADERS, then a complete 200 response
 *   zero-window-upload       initial SETTINGS advertise INITIAL_WINDOW_SIZE 0; after the first
 *                            request HEADERS the peer sends a PING, rejects DATA until both the
 *                            PING acknowledgement and a second bodyless request HEADERS arrive,
 *                            then grants stream credit in 20,000-octet WINDOW_UPDATE steps,
 *                            adding the next step only when the current one is consumed; the
 *                            connection credit uses the protocol-default 65,535 octets
 *   mux-receive-window       one request HEADERS, then a 200 head and 70,000 wire DATA octets:
 *                            exactly the initial 65,535-octet connection and stream credit in
 *                            four frames (the first padded), a PING, then the final 4,465
 *                            octets only after the client returned enough stream and connection
 *                            credit before the PING acknowledgement; the application body is
 *                            69,992 indexed octets
 *   mux-interleaved-upload   two request HEADERS, then the two request bodies under the shared
 *                            connection credit: stream 1 carries 70,000 indexed octets (octet i
 *                            is i % 251) and stream 3 carries a distinct 4,096 indexed octets
 *                            (octet i is (i + 128) % 251); after the protocol-default
 *                            65,535-octet connection credit is spent, stream-0 WINDOW_UPDATEs
 *                            return it in 1,024-octet increments, and each stream is replenished
 *                            the same way only when its own credit is spent; both streams are
 *                            answered 200 after their bodies end
 *   settings-omit-max-frame  initial SETTINGS advertising MAX_FRAME_SIZE 32,768, then a later
 *                            SETTINGS that omits it after the first acknowledgement; the first
 *                            response follows the update's acknowledgement, and the second
 *                            request is one 16,385-octet HEADERS frame on stream 3, answered
 *                            with a 201 head and `frame-size-preserved`
 *
 * TLS modes take the certificate and key as two further arguments, complete a verified handshake,
 * print `ALPN <protocol>` (or `ALPN none`), and then behave as their mode names:
 *   tls-h2-response          select h2, serve the one-stream 200 head, `hello` body and
 *                            `x-tail: done` trailer
 *   tls-h2-close             select h2, report the ALPN selection, wait for the client to close
 *                            without expecting any application byte, then print `CLOSED <octets>`
 *   tls-h3                   select h3, report the ALPN selection, then wait for the client
 *   tls-h1                   select http/1.1, serve the fixed HTTP/1.1 200 response
 *   tls-no-alpn              select no protocol, report `ALPN none`, serve the fixed HTTP/1.1 200
 *                            response
 *   tls-h2-two-stream        select h2, read both request HEADERS, report `STREAMS <id> <id>`,
 *                            serve the first stream with status 200 and body `first` and the
 *                            second with status 201 and body `second` on the one connection, then
 *                            report the client's close as `CLOSE close-notify` or `CLOSE abrupt`
 *   tls-h2-peer-close        select h2, read both request HEADERS, report `STREAMS <id> <id>`,
 *                            send the peer's close_notify, and exit without a response
 *   tls-h2-truncated         select h2, read both request HEADERS, report `STREAMS <id> <id>`,
 *                            send a DATA frame header that announces more payload than follows,
 *                            then end the TCP stream without a close_notify
 *
 * Every connection is served on the calling thread: each case starts one peer instance, runs
 * one exchange, and stops it. The peer never reads a public network interface.
 */

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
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
  FRAME_WINDOW_UPDATE = 0x8,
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

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* Read frames until `count` request HEADERS have arrived, recording their stream identifiers in
 * the order the client emitted them. */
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

/* Read frames until the client's RST_STREAM for `stream_id` arrives. */
static int await_reset(int fd, uint32_t stream_id) {
  for (int index = 0; index < 64; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type == FRAME_RST_STREAM && stream == stream_id)
      return 0;
  }
  return -1;
}

/* Send the server's initial SETTINGS naming an explicit MAX_FRAME_SIZE. */
static int send_server_max_frame_size(int fd, uint32_t limit) {
  unsigned char payload[6] = {
    0x00, 0x05,
    (unsigned char)((limit >> 24) & 0xffu),
    (unsigned char)((limit >> 16) & 0xffu),
    (unsigned char)((limit >> 8) & 0xffu),
    (unsigned char)(limit & 0xffu)
  };
  return send_frame(fd, FRAME_SETTINGS, 0, 0, payload, sizeof payload);
}

/* Read frames until one of the client's SETTINGS acknowledgements arrives. */
static int await_settings_ack(int fd) {
  for (int index = 0; index < 64; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    free(payload);
    if (type == FRAME_SETTINGS && (flags & FLAG_ACK))
      return 0;
  }
  return -1;
}

/* Read frames until one further SETTINGS acknowledgement and the first request HEADERS have
 * arrived, recording that request's stream identifier. */
static int await_ack_and_first_request(int fd, uint32_t *stream_id) {
  int saw_request = 0;
  int saw_ack = 0;
  for (int index = 0; index < 64 && !(saw_request && saw_ack); index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type == FRAME_SETTINGS && (flags & FLAG_ACK))
      saw_ack = 1;
    else if (type == FRAME_HEADERS && !saw_request) {
      *stream_id = stream;
      saw_request = 1;
    }
  }
  return saw_request && saw_ack ? 0 : -1;
}

/* Read frames until the caller's next request arrives: one HEADERS frame on `stream_id` whose
 * payload is exactly `length` octets and no larger than the peer's advertised `limit`. */
static int await_second_request(int fd, uint32_t stream_id, size_t length, size_t limit) {
  for (int index = 0; index < 64; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    size_t payload_length =
        ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type != FRAME_HEADERS)
      continue;
    if (stream != stream_id || payload_length != length || payload_length > limit)
      return -1;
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

/* Send one WINDOW_UPDATE for `stream_id`, granting `increment` octets of send credit. */
static int send_window_update(int fd, uint32_t stream_id, uint32_t increment) {
  unsigned char payload[4] = {
    (unsigned char)((increment >> 24) & 0x7fu),
    (unsigned char)((increment >> 16) & 0xffu),
    (unsigned char)((increment >> 8) & 0xffu),
    (unsigned char)(increment & 0xffu)
  };
  return send_frame(fd, FRAME_WINDOW_UPDATE, 0, stream_id, payload, sizeof payload);
}

/* Wait for the PING acknowledgement and second request HEADERS before granting
 * stream credit, rejecting any DATA received before both markers. These are
 * reader/control-progress evidence only; they do not establish whether the
 * body sender has run or parked. The ordered Carrier trace checks that no
 * stream-1 DATA write precedes WINDOW_UPDATE. No clock is involved. */
static int await_upload_barrier(int fd, uint32_t first_id, uint32_t *second_id) {
  int saw_ping_ack = 0;
  int saw_second = 0;
  for (int index = 0; index < 128 && !(saw_ping_ack && saw_second); index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream = frame_stream_id(header);
    free(payload);
    if (type == FRAME_DATA)
      return -1;
    if (type == FRAME_PING && (flags & FLAG_ACK))
      saw_ping_ack = 1;
    else if (type == FRAME_HEADERS && stream != first_id) {
      *second_id = stream;
      saw_second = 1;
    }
  }
  return saw_ping_ack && saw_second ? 0 : -1;
}

/* Read the request body on `stream_id`, accounting every DATA payload against the then-outstanding
 * stream credit, the connection send window, and the peer's 16,384-octet frame limit. The caller
 * has already granted one `increment`-octet stream window, and the peer grants the next increment
 * only once the current one has been consumed, so a frame above the outstanding credit is an
 * overrun. The frame payload must be the deterministic 70,000-octet indexed body, and END_STREAM
 * must fall on the frame that completes it. Consumed connection credit is returned with connection
 * WINDOW_UPDATEs, so the protocol's default 65,535-octet window is not a ceiling. Any legal DATA
 * segmentation is accepted; no frame count or frame size is expected. No clock is involved. */
static int read_upload_frames(int fd, uint32_t stream_id, uint32_t increment) {
  enum { BODY_SIZE = 70000, FRAME_LIMIT = 16384, CONNECTION_WINDOW = 65535 };
  uint32_t stream_credit = increment;
  uint32_t connection_credit = CONNECTION_WINDOW;
  size_t received = 0;
  for (int index = 0; index < 8192; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
    uint32_t stream = frame_stream_id(header);
    int invalid = 0;
    if (type == FRAME_DATA) {
      if (stream != stream_id || length > FRAME_LIMIT ||
          length > stream_credit || length > connection_credit ||
          received + length > BODY_SIZE) {
        invalid = 1;
      } else {
        for (size_t octet = 0; octet < length; octet++) {
          if (payload[octet] != (unsigned char)((received + octet) % 251)) {
            invalid = 1;
            break;
          }
        }
      }
    }
    if (!invalid && type == FRAME_DATA) {
      received += length;
      stream_credit -= (uint32_t)length;
      connection_credit -= (uint32_t)length;
      if (flags & FLAG_END_STREAM) {
        free(payload);
        return received == BODY_SIZE ? 0 : -1;
      }
      /* Return the consumed connection credit, then grant the next stream step only after the
       * current one has been fully spent. */
      if (length > 0) {
        if (send_window_update(fd, 0, (uint32_t)length) != 0) {
          free(payload);
          return -1;
        }
        connection_credit += (uint32_t)length;
      }
      if (length > 0 && stream_credit == 0) {
        if (send_window_update(fd, stream_id, increment) != 0) {
          free(payload);
          return -1;
        }
        stream_credit += increment;
      }
    }
    free(payload);
    if (invalid)
      return -1;
  }
  return -1;
}

/* Send one DATA frame on `stream_id` whose wire payload is exactly `wire_length` octets and whose
 * application octets continue the deterministic indexed body from `*index` (octet i is i % 251).
 * A padded frame carries the PADDED flag, a one-octet pad length of 7 and seven padding octets,
 * which the receiver must charge to flow control but strip from the application body. */
static int send_indexed_data(int fd, uint32_t stream_id, unsigned flags, size_t wire_length,
                             int padded, size_t *index) {
  unsigned char *payload = malloc(wire_length == 0 ? 1 : wire_length);
  if (payload == NULL)
    return -1;
  size_t app_length = padded ? wire_length - 8 : wire_length;
  size_t used = 0;
  if (padded)
    payload[used++] = 7;
  for (size_t octet = 0; octet < app_length; octet++)
    payload[used + octet] = (unsigned char)((*index + octet) % 251);
  *index += app_length;
  used += app_length;
  if (padded)
    for (int pad = 0; pad < 7; pad++)
      payload[used++] = 0;
  int result = send_frame(fd, FRAME_DATA, flags, stream_id, payload, wire_length);
  free(payload);
  return result;
}

/* Read client frames until the PING acknowledgement arrives, summing the WINDOW_UPDATE credit the
 * client returned for `stream_id` and for stream 0 before that acknowledgement. No clock is
 * involved; a bounded frame count ends the wait. */
static int await_update_barrier(int fd, uint32_t stream_id, size_t *stream_credit,
                                size_t *connection_credit) {
  for (int index = 0; index < 512; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
    uint32_t stream = frame_stream_id(header);
    if (type == FRAME_PING && (flags & FLAG_ACK)) {
      free(payload);
      return 0;
    }
    if (type == FRAME_WINDOW_UPDATE) {
      uint32_t increment;
      if (length != 4) {
        free(payload);
        return -1;
      }
      increment = ((uint32_t)(payload[0] & 0x7fu) << 24) |
                  ((uint32_t)payload[1] << 16) |
                  ((uint32_t)payload[2] << 8) | (uint32_t)payload[3];
      if (stream == stream_id)
        *stream_credit += increment;
      else if (stream == 0)
        *connection_credit += increment;
    }
    free(payload);
  }
  return -1;
}

/* A complete valid response on one stream: `:status 200` followed by a body that ends it. */
static int send_ok_response_on(int fd, uint32_t stream_id) {
  static const unsigned char status_ok[] = {0x88};
  if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, stream_id,
                 status_ok, sizeof status_ok) != 0)
    return -1;
  return send_frame(fd, FRAME_DATA, FLAG_END_STREAM, stream_id,
                    (const unsigned char *)"ok", 2);
}

/* Read the two interleaved request bodies of `mux-interleaved-upload` and answer each stream once
 * both have ended. Stream 1 carries `LARGE_BODY` indexed octets whose octet i is i % 251, and
 * stream 3 carries `SMALL_BODY` indexed octets whose octet i is (i + 128) % 251. The connection
 * send window starts at the protocol default 65,535 octets and each stream window at the same
 * default. Every DATA payload is charged against the then-outstanding connection credit, its own
 * stream's credit, and the default 16,384-octet frame limit before its bytes are compared with
 * that stream's indexed body. Once the connection credit is spent the peer returns it in
 * 1,024-octet stream-0 increments, and it returns a stream's credit in the same step only when
 * that stream's credit is spent; each increment is sent only after the previous one has been
 * consumed. END_STREAM must fall exactly on the frame that completes a body. Any DATA
 * segmentation and any arrival order across the two streams is accepted. No clock is involved. */
static int read_interleaved_uploads(int fd) {
  enum {
    LARGE_BODY = 70000,
    SMALL_BODY = 4096,
    FRAME_LIMIT = 16384,
    INITIAL_WINDOW = 65535,
    CREDIT_STEP = 1024
  };
  const uint32_t stream_ids[2] = {1, 3};
  const size_t expected[2] = {LARGE_BODY, SMALL_BODY};
  const unsigned pattern_shift[2] = {0, 128};
  size_t received[2] = {0, 0};
  uint32_t stream_credit[2] = {INITIAL_WINDOW, INITIAL_WINDOW};
  uint32_t connection_credit = INITIAL_WINDOW;
  int ended[2] = {0, 0};
  int completed = 0;
  for (int index = 0; index < 8192 && completed < 2; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (read_frame(fd, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    unsigned flags = header[4];
    size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) |
                    (size_t)header[2];
    uint32_t stream = frame_stream_id(header);
    int slot = stream == stream_ids[0] ? 0 : stream == stream_ids[1] ? 1 : -1;
    int invalid = 0;
    if (type == FRAME_DATA) {
      if (slot < 0 || ended[slot] || length > FRAME_LIMIT ||
          length > stream_credit[slot] || length > connection_credit ||
          received[slot] + length > expected[slot]) {
        invalid = 1;
      } else {
        for (size_t octet = 0; octet < length; octet++) {
          if (payload[octet] !=
              (unsigned char)((received[slot] + octet + pattern_shift[slot]) % 251)) {
            invalid = 1;
            break;
          }
        }
      }
    }
    if (type == FRAME_DATA && invalid) {
      free(payload);
      return -1;
    }
    if (type != FRAME_DATA) {
      free(payload);
      continue;
    }
    received[slot] += length;
    stream_credit[slot] -= (uint32_t)length;
    connection_credit -= (uint32_t)length;
    int ends = (flags & FLAG_END_STREAM) != 0;
    if (received[slot] == expected[slot]) {
      if (!ends) {
        free(payload);
        return -1;
      }
      ended[slot] = 1;
      completed++;
    } else if (ends) {
      free(payload);
      return -1;
    }
    free(payload);
    if (completed == 2)
      break;
    if (connection_credit == 0) {
      if (send_window_update(fd, 0, CREDIT_STEP) != 0)
        return -1;
      connection_credit += CREDIT_STEP;
    }
    if (!ended[slot] && stream_credit[slot] == 0) {
      if (send_window_update(fd, stream_ids[slot], CREDIT_STEP) != 0)
        return -1;
      stream_credit[slot] += CREDIT_STEP;
    }
  }
  if (completed != 2)
    return -1;
  if (send_ok_response_on(fd, stream_ids[0]) != 0)
    return -1;
  if (send_ok_response_on(fd, stream_ids[1]) != 0)
    return -1;
  return 0;
}

/* A complete valid response: `:status 200` followed by a body that ends the stream. */
static int send_valid_response(int fd) {
  static const unsigned char status_ok[] = {0x88};
  if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, 1, status_ok, sizeof status_ok) != 0)
    return -1;
  return send_frame(fd, FRAME_DATA, FLAG_END_STREAM, 1,
                    (const unsigned char *)"ok", 2);
}

/* The client's one protocol the peer agrees to select, if the client offered it. A client that
 * did not offer it fails the handshake rather than continuing without a protocol. */
static int select_alpn(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                       const unsigned char *in, unsigned int inlen, void *arg) {
  (void)ssl;
  const char *wanted = arg;
  size_t wanted_length = strlen(wanted);
  unsigned int used = 0;
  while (used < inlen) {
    unsigned int length = in[used];
    if (used + 1 + length > inlen)
      break;
    if ((size_t)length == wanted_length &&
        memcmp(in + used + 1, wanted, wanted_length) == 0) {
      *out = in + used + 1;
      *outlen = (unsigned char)length;
      return SSL_TLSEXT_ERR_OK;
    }
    used += 1 + length;
  }
  return SSL_TLSEXT_ERR_ALERT_FATAL;
}

static int tls_send_all(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = (const unsigned char *)data;
  while (length > 0) {
    int chunk = length > (size_t)INT_MAX ? INT_MAX : (int)length;
    int sent = SSL_write(ssl, bytes, chunk);
    if (sent <= 0)
      return -1;
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int tls_recv_exact(SSL *ssl, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    int chunk = length - used > (size_t)INT_MAX ? INT_MAX : (int)(length - used);
    int received = SSL_read(ssl, buffer + used, chunk);
    if (received <= 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

static int tls_send_frame(SSL *ssl, unsigned type, unsigned flags, uint32_t stream_id,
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
  if (tls_send_all(ssl, header, sizeof header) != 0)
    return -1;
  if (length > 0 && tls_send_all(ssl, payload, length) != 0)
    return -1;
  return 0;
}

static int tls_read_frame(SSL *ssl, unsigned char header[9], unsigned char **payload_out) {
  if (tls_recv_exact(ssl, header, 9) != 0)
    return -1;
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  unsigned char *payload = malloc(length == 0 ? 1 : length);
  if (payload == NULL)
    return -1;
  if (length > 0 && tls_recv_exact(ssl, payload, length) != 0) {
    free(payload);
    return -1;
  }
  *payload_out = payload;
  return 0;
}

/* Consume the client preface and its SETTINGS frame over the decrypted channel. */
static int tls_read_client_hello(SSL *ssl) {
  unsigned char preface[24];
  if (tls_recv_exact(ssl, preface, sizeof preface) != 0)
    return -1;
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (tls_read_frame(ssl, header, &payload) != 0)
    return -1;
  free(payload);
  if (header[3] != FRAME_SETTINGS)
    return -1;
  return 0;
}

/* Read frames until the request HEADERS on stream 1 arrives over the decrypted channel. */
static int tls_await_request(SSL *ssl) {
  for (int index = 0; index < 16; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (tls_read_frame(ssl, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    free(payload);
    if (type == FRAME_HEADERS)
      return 0;
  }
  return -1;
}

/* Read frames until the client's two request HEADERS over the decrypted channel arrive, in wire
 * order, and retain their stream identifiers. SETTINGS acknowledgements and other control frames
 * between the preface and the requests are consumed. */
static int tls_read_request_ids(SSL *ssl, uint32_t ids[2]) {
  size_t found = 0;
  for (int index = 0; index < 32 && found < 2; index++) {
    unsigned char header[9];
    unsigned char *payload = NULL;
    if (tls_read_frame(ssl, header, &payload) != 0)
      return -1;
    unsigned type = header[3];
    uint32_t stream_id = frame_stream_id(header);
    free(payload);
    if (type != FRAME_HEADERS)
      continue;
    if (stream_id == 0 || (stream_id & 1u) == 0)
      return -1;
    if (found > 0 && stream_id <= ids[0])
      return -1;
    ids[found++] = stream_id;
  }
  return found == 2 ? 0 : -1;
}

/* Send a DATA frame header announcing `declared` payload octets, then only `sent` of them. The
 * transport is ended by the caller without a close_notify, so the client sees a truncated frame
 * rather than a clean end. */
static int tls_send_truncated_data(SSL *ssl, uint32_t stream_id, size_t declared, size_t sent) {
  unsigned char header[9];
  header[0] = (unsigned char)((declared >> 16) & 0xffu);
  header[1] = (unsigned char)((declared >> 8) & 0xffu);
  header[2] = (unsigned char)(declared & 0xffu);
  header[3] = (unsigned char)FRAME_DATA;
  header[4] = 0;
  header[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  header[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  header[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  header[8] = (unsigned char)(stream_id & 0xffu);
  if (tls_send_all(ssl, header, sizeof header) != 0)
    return -1;
  return sent > 0 ? tls_send_all(ssl, "trunc", sent) : 0;
}

/* Read until the client's half closes, then report whether its last record was the TLS close
 * alert (`CLOSE close-notify`) or the transport simply stopped (`CLOSE abrupt`). */
static int tls_report_client_close(SSL *ssl) {
  unsigned char sink[4096];
  for (;;) {
    int received = SSL_read(ssl, sink, (int)sizeof sink);
    if (received > 0)
      continue;
    int error = SSL_get_error(ssl, received);
    int clean = (SSL_get_shutdown(ssl) & SSL_RECEIVED_SHUTDOWN) != 0 &&
                (error == SSL_ERROR_ZERO_RETURN || error == SSL_ERROR_SYSCALL);
    printf("CLOSE %s\n", clean ? "close-notify" : "abrupt");
    fflush(stdout);
    return 0;
  }
}

/* Read the HTTP/1.x request head up to the empty line that ends it. */
static int tls_read_h1_request(SSL *ssl) {
  size_t used = 0;
  unsigned char buffer[4096];
  while (used + 4 <= sizeof buffer) {
    int received = SSL_read(ssl, buffer + used, (int)(sizeof buffer - used));
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t index = 3; index < used; index++) {
      if (buffer[index - 3] == '\r' && buffer[index - 2] == '\n' &&
          buffer[index - 1] == '\r' && buffer[index] == '\n')
        return 0;
    }
  }
  return -1;
}

/* Read until the client closes, counting the application octets it sent. A handshake refusal
 * leaves the connection open on the client side, so the caller stops the peer rather than
 * waiting here. */
static size_t tls_drain_count(SSL *ssl) {
  unsigned char sink[4096];
  size_t total = 0;
  for (;;) {
    int received = SSL_read(ssl, sink, (int)sizeof sink);
    if (received <= 0)
      return total;
    total += (size_t)received;
  }
}

static SSL_CTX *make_server_context(const char *cert, const char *key) {
  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL) {
    ERR_print_errors_fp(stderr);
    return NULL;
  }
  if (SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_use_certificate_chain_file(context, cert) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  if (SSL_CTX_use_PrivateKey_file(context, key, SSL_FILETYPE_PEM) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  if (SSL_CTX_check_private_key(context) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return NULL;
  }
  return context;
}

/* Serve one TLS connection in `mode`. The certificate is the DNS name `localhost`; the peer
 * binds loopback and never reaches another interface. */
static int serve_tls(int client, const char *mode, const char *cert, const char *key) {
  SSL_CTX *context = make_server_context(cert, key);
  if (context == NULL)
    return -1;
  const char *selection = NULL;
  if (strcmp(mode, "tls-h2-response") == 0 || strcmp(mode, "tls-h2-close") == 0 ||
      strcmp(mode, "tls-h2-two-stream") == 0 ||
      strcmp(mode, "tls-h2-peer-close") == 0 ||
      strcmp(mode, "tls-h2-truncated") == 0)
    selection = "h2";
  else if (strcmp(mode, "tls-h3") == 0)
    selection = "h3";
  else if (strcmp(mode, "tls-h1") == 0)
    selection = "http/1.1";
  else if (strcmp(mode, "tls-no-alpn") == 0)
    selection = NULL;
  else {
    fprintf(stderr, "h2-peer: unknown TLS mode %s\n", mode);
    SSL_CTX_free(context);
    return -1;
  }
  if (selection != NULL)
    SSL_CTX_set_alpn_select_cb(context, select_alpn, (void *)selection);

  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    ERR_print_errors_fp(stderr);
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_set_fd(ssl, client) != 1) {
    ERR_print_errors_fp(stderr);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  if (SSL_accept(ssl) != 1) {
    fprintf(stderr, "h2-peer: TLS handshake did not complete\n");
    ERR_print_errors_fp(stderr);
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }

  const unsigned char *selected = NULL;
  unsigned int selected_length = 0;
  SSL_get0_alpn_selected(ssl, &selected, &selected_length);
  if (selected_length > 0)
    printf("ALPN %.*s\n", (int)selected_length, (const char *)selected);
  else
    printf("ALPN none\n");
  fflush(stdout);

  int result = 0;
  if (strcmp(mode, "tls-h2-response") == 0) {
    /* `:status 200`, then `hello`, then `x-tail: done` ending the stream. */
    static const unsigned char head[] = {0x88};
    static const unsigned char tail[] = {
      0x00, 0x06, 'x', '-', 't', 'a', 'i', 'l', 0x04, 'd', 'o', 'n', 'e'
    };
    if (tls_read_client_hello(ssl) != 0)
      result = -1;
    if (result == 0 && tls_send_frame(ssl, FRAME_SETTINGS, 0, 0, NULL, 0) != 0)
      result = -1;
    if (result == 0 && tls_await_request(ssl) != 0)
      result = -1;
    if (result == 0 &&
        tls_send_frame(ssl, FRAME_HEADERS, FLAG_END_HEADERS, 1, head, sizeof head) != 0)
      result = -1;
    if (result == 0 &&
        tls_send_frame(ssl, FRAME_DATA, 0, 1, (const unsigned char *)"hello", 5) != 0)
      result = -1;
    if (result == 0 &&
        tls_send_frame(ssl, FRAME_HEADERS,
                       FLAG_END_HEADERS | FLAG_END_STREAM, 1, tail, sizeof tail) != 0)
      result = -1;
  } else if (strcmp(mode, "tls-h2-close") == 0) {
    size_t received = tls_drain_count(ssl);
    printf("CLOSED %zu\n", received);
    fflush(stdout);
  } else if (strcmp(mode, "tls-h2-two-stream") == 0 ||
             strcmp(mode, "tls-h2-peer-close") == 0 ||
             strcmp(mode, "tls-h2-truncated") == 0) {
    /* The peer's initial SETTINGS, then the two bodyless request HEADERS. The request
     * identifiers are reported, so a caller can bind both streams to this one TLS handshake. */
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
    uint32_t ids[2] = {0, 0};
    if (tls_read_client_hello(ssl) != 0)
      result = -1;
    if (result == 0 && tls_send_frame(ssl, FRAME_SETTINGS, 0, 0, NULL, 0) != 0)
      result = -1;
    if (result == 0 && tls_read_request_ids(ssl, ids) != 0)
      result = -1;
    if (result == 0) {
      printf("STREAMS %u %u\n", (unsigned)ids[0], (unsigned)ids[1]);
      fflush(stdout);
    }
    if (result == 0 && strcmp(mode, "tls-h2-two-stream") == 0) {
      if (tls_send_frame(ssl, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                         head_ok, sizeof head_ok) != 0)
        result = -1;
      if (result == 0 &&
          tls_send_frame(ssl, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                         head_created, sizeof head_created) != 0)
        result = -1;
      if (result == 0 &&
          tls_send_frame(ssl, FRAME_DATA, FLAG_END_STREAM, ids[0],
                         (const unsigned char *)"first", 5) != 0)
        result = -1;
      if (result == 0 &&
          tls_send_frame(ssl, FRAME_DATA, FLAG_END_STREAM, ids[1],
                         (const unsigned char *)"second", 6) != 0)
        result = -1;
      /* Both streams are complete; the caller's close is the next event on this connection. */
      if (result == 0 && tls_report_client_close(ssl) != 0)
        result = -1;
    } else if (result == 0 && strcmp(mode, "tls-h2-peer-close") == 0) {
      /* A clean close of the whole connection while both handles are still active: no stream
       * received END_STREAM. */
      if (SSL_shutdown(ssl) < 0)
        result = -1;
      printf("CLOSE sent\n");
      fflush(stdout);
    } else if (result == 0 && strcmp(mode, "tls-h2-truncated") == 0) {
      /* A frame that stops mid-payload, then an abortive transport close with no close_notify,
       * while both request streams are still active. */
      if (tls_send_truncated_data(ssl, ids[0], 64, 5) != 0)
        result = -1;
      printf("TRUNCATED sent\n");
      fflush(stdout);
    }
  } else if (strcmp(mode, "tls-h3") == 0) {
    (void)tls_drain_count(ssl);
  } else {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    if (tls_read_h1_request(ssl) != 0)
      result = -1;
    if (result == 0 && tls_send_all(ssl, reply, sizeof(reply) - 1) != 0)
      result = -1;
    if (result == 0 && tls_send_all(ssl, "hello", 5) != 0)
      result = -1;
    SSL_shutdown(ssl);
  }

  SSL_free(ssl);
  SSL_CTX_free(context);
  return result;
}

static int serve_mode(int fd, const char *mode) {
  if (read_client_hello(fd) != 0)
    return -1;

  if (strcmp(mode, "two-stream-interleaved") == 0 ||
      strcmp(mode, "two-stream-cancel") == 0 ||
      strcmp(mode, "two-stream-deadline") == 0) {
    /* `:status 200` as static index 8, and `:status 201` as a literal without indexing whose
     * name index is 8. */
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
    /* `x: z` as a literal with incremental indexing: the block's only entry, so it is dynamic
     * index 62 once inserted. The name and value are literal, so the block adds no static
     * reference of its own. */
    static const unsigned char late_insert[] = {
      0x40, 0x01, 'x', 0x01, 'z'
    };
    /* `:status 201`, then dynamic index 62: the entry the late block on the reset stream
     * inserted. */
    static const unsigned char head_created_after_insert[] = {
      0x08, 0x03, '2', '0', '1', 0xbe
    };
    uint32_t ids[2] = {0, 0};
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (read_request_ids(fd, ids, 2) != 0)
      return -1;
    if (strcmp(mode, "two-stream-cancel") == 0) {
      /* The first stream's head, then its reset. Once the reset is observed, the late HEADERS
       * block on that stream inserts `x: z` into the connection-wide dynamic table, and only
       * then does the second stream's head reference it. A client that skips decoding a reset
       * stream's late block therefore cannot report the second stream's response. */
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                     head_ok, sizeof head_ok) != 0)
        return -1;
      if (await_reset(fd, ids[0]) != 0)
        return -1;
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                     late_insert, sizeof late_insert) != 0)
        return -1;
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                     head_created_after_insert,
                     sizeof head_created_after_insert) != 0)
        return -1;
      if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                     (const unsigned char *)"alive", 5) != 0)
        return -1;
    } else {
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[0],
                     head_ok, sizeof head_ok) != 0)
        return -1;
      if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                     head_created, sizeof head_created) != 0)
        return -1;
      if (strcmp(mode, "two-stream-interleaved") == 0) {
        /* Three DATA frames across two streams: the second stream completes first. */
        if (send_frame(fd, FRAME_DATA, 0, ids[0],
                       (const unsigned char *)"first-", 6) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                       (const unsigned char *)"second", 6) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[0],
                       (const unsigned char *)"body", 4) != 0)
          return -1;
      } else {
        /* Wait for the client's reset of the first stream, then finish the second. The late
         * DATA frame for the reset stream precedes the surviving stream's completion, so a
         * client that wrongly ends the connection on it cannot report the second stream's
         * response. */
        if (await_reset(fd, ids[0]) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[0],
                       (const unsigned char *)"late", 4) != 0)
          return -1;
        if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                       (const unsigned char *)"alive", 5) != 0)
          return -1;
      }
    }
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "two-stream-goaway") == 0) {
    /* Both request streams are still active when the peer ends the connection. The last-stream
     * identifier is 1 even though stream 3 was already opened, so the caller's handles must
     * carry the peer's code and identifier rather than a locally invented value. */
    static const unsigned char payload[] = {
      0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0b
    };
    uint32_t ids[2] = {0, 0};
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (read_request_ids(fd, ids, 2) != 0)
      return -1;
    if (send_frame(fd, FRAME_GOAWAY, 0, 0, payload, sizeof payload) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "two-stream-reset") == 0) {
    /* The peer resets the first request stream and completes the second one. The surviving
     * stream's response must still arrive after the reset, bound to its own identifier. */
    static const unsigned char reset[] = {0x00, 0x00, 0x00, 0x07};
    static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
    uint32_t ids[2] = {0, 0};
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (read_request_ids(fd, ids, 2) != 0)
      return -1;
    if (send_frame(fd, FRAME_RST_STREAM, 0, ids[0], reset, sizeof reset) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, ids[1],
                   head_created, sizeof head_created) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, ids[1],
                   (const unsigned char *)"sibling", 7) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "mux-single") == 0) {
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (await_request(fd) != 0)
      return -1;
    if (send_valid_response(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "settings-omit-max-frame") == 0) {
    /* MAX_FRAME_SIZE 32,768 in the initial SETTINGS; the later SETTINGS omits it. Each update is
     * acknowledged in turn, and the first response follows the update's acknowledgement, so the
     * caller's first completion orders the update before its large second submission. */
    enum { ADVERTISED_MAX_FRAME_SIZE = 32768, LARGE_REQUEST_HEADERS = 16385 };
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char head_created[] = {0x08, 0x03, '2', '0', '1'};
    uint32_t first_id = 0;
    if (send_server_max_frame_size(fd, ADVERTISED_MAX_FRAME_SIZE) != 0)
      return -1;
    if (await_settings_ack(fd) != 0)
      return -1;
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (await_ack_and_first_request(fd, &first_id) != 0)
      return -1;
    if (first_id != 1)
      return -1;
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, first_id,
                   head_ok, sizeof head_ok) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, first_id,
                   (const unsigned char *)"ready", 5) != 0)
      return -1;
    if (await_second_request(fd, first_id + 2, LARGE_REQUEST_HEADERS,
                             ADVERTISED_MAX_FRAME_SIZE) != 0)
      return -1;
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, first_id + 2,
                   head_created, sizeof head_created) != 0)
      return -1;
    if (send_frame(fd, FRAME_DATA, FLAG_END_STREAM, first_id + 2,
                   (const unsigned char *)"frame-size-preserved", 20) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "zero-window-upload") == 0) {
    /* Advertise INITIAL_WINDOW_SIZE 0 and a 16,384-octet MAX_FRAME_SIZE, so the body sender starts
     * with no stream credit and a bounded frame. The caller submits the body request first and a
     * second, bodyless request on another stream while the sender has no credit; the peer rejects
     * any DATA until both the reader's PING acknowledgement and that second request HEADERS have
     * arrived. Only then does it grant stream credit in 20,000-octet steps, adding the next step
     * when the current one has been consumed, and it accounts the connection window from the
     * protocol default 65,535. No clock or elapsed-time check is involved. */
    static const unsigned char upload_settings[] = {
      0x00, 0x04, 0x00, 0x00, 0x00, 0x00,  /* INITIAL_WINDOW_SIZE 0 */
      0x00, 0x05, 0x00, 0x00, 0x40, 0x00   /* MAX_FRAME_SIZE 16,384 */
    };
    static const unsigned char ping_payload[] = {
      'z', 'e', 'r', 'o', 'w', 'i', 'n', 'd'
    };
    enum { UPLOAD_CREDIT = 20000 };
    uint32_t first_id = 0;
    uint32_t second_id = 0;
    if (send_frame(fd, FRAME_SETTINGS, 0, 0, upload_settings,
                   sizeof upload_settings) != 0)
      return -1;
    if (read_request_ids(fd, &first_id, 1) != 0)
      return -1;
    if (first_id == 0)
      return -1;
    if (send_frame(fd, FRAME_PING, 0, 0, ping_payload, sizeof ping_payload) != 0)
      return -1;
    if (await_upload_barrier(fd, first_id, &second_id) != 0)
      return -1;
    if (second_id == 0 || second_id == first_id)
      return -1;
    if (send_window_update(fd, first_id, UPLOAD_CREDIT) != 0)
      return -1;
    if (read_upload_frames(fd, first_id, UPLOAD_CREDIT) != 0)
      return -1;
    if (send_ok_response_on(fd, second_id) != 0)
      return -1;
    if (send_ok_response_on(fd, first_id) != 0)
      return -1;
    drain(fd);
    return 0;
  }

  if (strcmp(mode, "mux-interleaved-upload") == 0) {
    /* Both request HEADERS arrive before any body byte, because the caller releases its body
     * sources only after both submissions returned. The peer answers each stream only after both
     * request bodies have ended, so a response never depends on which sender ran first. */
    uint32_t ids[2] = {0, 0};
    if (send_server_settings(fd, 0) != 0)
      return -1;
    if (read_request_ids(fd, ids, 2) != 0)
      return -1;
    if (!((ids[0] == 1 && ids[1] == 3) || (ids[0] == 3 && ids[1] == 1)))
      return -1;
    if (read_interleaved_uploads(fd) != 0)
      return -1;
    drain(fd);
    return 0;
  }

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

  if (strcmp(mode, "mux-receive-window") == 0) {
    /* A 200 head, then exactly the protocol-default 65,535 octets of connection and stream
     * receive credit across four DATA frames. The first frame is padded (a one-octet pad length
     * and seven padding octets), so the four frames carry 65,527 application octets. The peer
     * then sends a PING and reads the client's frames through its acknowledgement, summing the
     * stream and connection WINDOW_UPDATE credit returned before it. Only when both windows have
     * at least the final frame's 4,465 octets does it send that frame, ending the stream;
     * otherwise it resets the stream. The resulting body is 69,992 indexed octets. No clock is
     * involved. */
    enum { FIRST_WINDOW = 65535, FINAL_DATA = 4465 };
    static const unsigned char head_ok[] = {0x88};
    static const unsigned char ping_payload[] = {
      'r', 'e', 'c', 'v', 'w', 'n', 'd', 'w'
    };
    uint32_t stream_id = 1;
    size_t index = 0;
    size_t stream_credit = 0;
    size_t connection_credit = 0;
    if (send_frame(fd, FRAME_HEADERS, FLAG_END_HEADERS, stream_id,
                   head_ok, sizeof head_ok) != 0)
      return -1;
    if (send_indexed_data(fd, stream_id, FLAG_PADDED, 16384, 1, &index) != 0)
      return -1;
    if (send_indexed_data(fd, stream_id, 0, 16384, 0, &index) != 0)
      return -1;
    if (send_indexed_data(fd, stream_id, 0, 16384, 0, &index) != 0)
      return -1;
    if (send_indexed_data(fd, stream_id, 0, 16383, 0, &index) != 0)
      return -1;
    if (index != (size_t)(FIRST_WINDOW - 8))
      return -1;
    if (send_frame(fd, FRAME_PING, 0, 0, ping_payload, sizeof ping_payload) != 0)
      return -1;
    if (await_update_barrier(fd, stream_id, &stream_credit, &connection_credit) != 0)
      return -1;
    if (stream_credit >= FINAL_DATA && connection_credit >= FINAL_DATA) {
      if (send_indexed_data(fd, stream_id, FLAG_END_STREAM, FINAL_DATA, 0, &index) != 0)
        return -1;
      if (index != (size_t)(FIRST_WINDOW - 8 + FINAL_DATA))
        return -1;
    } else {
      static const unsigned char reset[] = {0x00, 0x00, 0x00, 0x08};
      if (send_frame(fd, FRAME_RST_STREAM, 0, stream_id, reset, sizeof reset) != 0)
        return -1;
    }
    drain(fd);
    return 0;
  }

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
  int tls_mode = 0;
  if (argc >= 2)
    tls_mode = strncmp(argv[1], "tls-", 4) == 0;
  if ((!tls_mode && argc != 2) || (tls_mode && argc != 4)) {
    fprintf(stderr, "usage: %s <mode> [<cert> <key>]\n", argv[0]);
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
  int result = tls_mode
      ? serve_tls(client, argv[1], argv[2], argv[3])
      : serve_mode(client, argv[1]);
  close(client);
  close(listener);
  return result == 0 ? 0 : 1;
}
