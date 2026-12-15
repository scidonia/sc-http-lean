/*
 * The package-local loopback RFC 6455 peer for the websocket-leanin checks.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection, serves one
 * script, and exits. It never binds a public interface and reaches no external service. With
 * `--cert` and `--key` the accepted connection is driven through OpenSSL's server API before the
 * WebSocket upgrade, so the client's verified `wss` path can be exercised against a trusted local
 * certificate.
 *
 * Every mode first reads the HTTP request head and prints `HEAD <hex octets>` on standard output,
 * so the check can bind the request it actually sent to the adapter's rendered head. The modes:
 *
 *   valid         send a valid 101 and a text frame in one write (the prefetched first frame)
 *   echo          echo text and binary with fragmented replies; answer ping; echo close
 *   ping-pong     send a ping, wait for the client's pong, then send text `pong-ok`
 *   close         send a close frame then read the client's close or end of stream
 *   close-reply-reset
 *                 send the 101 and a valid close in one write, wait for one byte on standard
 *                 input, then reset the carrier before the client's close reply is written,
 *                 reporting RESET once the reset has been sent
 *   close-barrier report the client's close, withhold the answering close until one byte arrives
 *                 on standard input, and report a carrier end before that as EARLY-EOF
 *   bad-accept    send a 101 whose Sec-WebSocket-Accept is wrong
 *   http-version-10
 *                 send a status line `HTTP/1.0 101` with otherwise valid Upgrade, Connection,
 *                 and Sec-WebSocket-Accept fields
 *   oversized     send a 101 then a data frame announcing 64 bytes with no payload
 *   fragment-limit
 *                 send a 101 then a fragmented text message whose initial frame and eight
 *                 empty continuation frames exceed a four-fragment bound
 *   fragment-header-limit
 *                 send a 101, a non-final text frame `a`, and only the header of a final
 *                 continuation announcing a one-octet payload, then half-close the write side
 *                 while still reading for the client's release
 *   empty-fragments
 *                 send a 101 and four zero-length data frames in one write: an initial non-final
 *                 empty text frame and three empty continuations, the last final, then answer
 *                 the client's close or observe its release
 *   close-fragment-limit
 *                 answer the client's close by sending an initial text frame and four empty
 *                 continuations before the peer's close response
 *   close-byte-limit
 *                 answer the client's close by sending a valid fragmented text message of five
 *                 cumulative payload octets in two frames before the peer's close response
 *   close-invalid-utf8
 *                 answer the client's close by sending a fragmented text message whose joined
 *                 octets are invalid UTF-8, then a valid close frame in the same write
 *   many-small-reads
 *                 send a 101 then one 4096-octet binary frame of the deterministic sequence
 *                 `i mod 256`, used with a one-octet TLS read chunk
 *   many-fragments
 *                 send a 101 then a binary message split into 16384 one-byte fragments
 *   socket-read   send a 101 then the deterministic 16384-octet stream `i mod 256` as two
 *                 messages: 10000 octets in a 6000-octet non-final binary frame and a
 *                 4000-octet final continuation, then the remaining 6384 octets in one final
 *                 binary frame, and wait for the client's close
 *   socket-write  send a 101 then read the client's binary messages, validating the opcode
 *                 sequence and every octet against `i mod 256` across message boundaries, print
 *                 MSG <payload-length> per completed message, and echo the client's close
 *   coalesced-frames
 *                 send the 101 and 48 complete small frames in one write, then answer the
 *                 client's close, so several frames arrive in one transport read
 *   bad-utf8      send a fragmented text message whose joined bytes are invalid UTF-8
 *   deadline      send a 101, print READY, then park until the client closes
 *   stop          send a 101, print READY, then park until the client closes
 *   disconnect    send a 101 and a truncated data frame, then close the carrier
 *   http-response read a plain HTTP request, report the head, answer 200 with Connection: close
 *   http-keepalive report the head, answer a reusable 200 and keep reading
 *   wss-echo      TLS handshake, then the `echo` script
 *
 * The peer computes the accept value from the parsed `Sec-WebSocket-Key` and validates that the
 * client's head carries `Upgrade: websocket` and `Connection: Upgrade`; a head that does not is a
 * protocol failure in the peer, not a silently accepted handshake.
 *
 * Usage:
 *   peer <mode> [--cert <pem> --key <pem>]
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define HEAD_CAP 65536u
#define WS_GUID "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

typedef struct {
  int fd;
  SSL *ssl;
} Conn;

static int send_all(Conn *conn, const void *data, size_t length) {
  const unsigned char *bytes = data;
  while (length > 0) {
    ssize_t sent;
    if (conn->ssl != NULL)
      sent = SSL_write(conn->ssl, bytes, (int)(length > 16384 ? 16384 : length));
    else
      sent = send(conn->fd, bytes, length, MSG_NOSIGNAL);
    if (sent <= 0) {
      if (conn->ssl != NULL) {
        int error = SSL_get_error(conn->ssl, (int)sent);
        if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE)
          continue;
      }
      return -1;
    }
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int read_some(Conn *conn, void *buffer, size_t capacity) {
  for (;;) {
    if (conn->ssl != NULL) {
      int received = SSL_read(conn->ssl, buffer, (int)capacity);
      if (received > 0)
        return received;
      int error = SSL_get_error(conn->ssl, received);
      if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE)
        continue;
      return -1;
    }
    ssize_t received = recv(conn->fd, buffer, capacity, 0);
    if (received < 0 && errno == EINTR)
      continue;
    return (int)received;
  }
}

static int read_exact(Conn *conn, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    int received = read_some(conn, buffer + used, length - used);
    if (received <= 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

static void print_hex(const unsigned char *bytes, size_t length) {
  for (size_t i = 0; i < length; i++)
    printf("%02x", bytes[i]);
}

static int read_head(Conn *conn, unsigned char *buffer, size_t capacity, size_t *used) {
  size_t filled = 0;
  while (filled < capacity) {
    int received = read_some(conn, buffer + filled, capacity - filled);
    if (received <= 0)
      return -1;
    filled += (size_t)received;
    for (size_t i = 3; i < filled; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        *used = filled;
        return 0;
      }
    }
  }
  return -1;
}

/* Find one request-head field. Names are ASCII and case-insensitive; the returned value is the
 * trimmed field value. Multiple occurrences are reported by the first value, which is enough for
 * the handshake fields this peer validates. */
static int field_value(const unsigned char *head, size_t length, const char *name,
                       char *out, size_t capacity) {
  size_t name_length = strlen(name);
  size_t start = 0;
  while (start < length) {
    size_t end = start;
    while (end < length && !(head[end] == '\r' && end + 1 < length && head[end + 1] == '\n'))
      end++;
    if (end == start)
      break;
    if (end - start > name_length && head[start + name_length] == ':' &&
        strncasecmp((const char *)head + start, name, name_length) == 0) {
      size_t value_start = start + name_length + 1;
      while (value_start < end && (head[value_start] == ' ' || head[value_start] == '\t'))
        value_start++;
      size_t value_end = end;
      while (value_end > value_start &&
             (head[value_end - 1] == ' ' || head[value_end - 1] == '\t'))
        value_end--;
      size_t value_length = value_end - value_start;
      if (value_length + 1 > capacity)
        value_length = capacity - 1;
      memcpy(out, head + value_start, value_length);
      out[value_length] = '\0';
      return 0;
    }
    start = end + 2;
  }
  return -1;
}

static int accept_key(const char *key, char *out, size_t capacity) {
  char material[512];
  int written = snprintf(material, sizeof(material), "%s%s", key, WS_GUID);
  if (written <= 0 || (size_t)written >= sizeof(material))
    return -1;
  unsigned char digest[SHA_DIGEST_LENGTH];
  SHA1((const unsigned char *)material, (size_t)written, digest);
  if (EVP_EncodeBlock((unsigned char *)out, digest, SHA_DIGEST_LENGTH) + 1 > (int)capacity)
    return -1;
  return 0;
}

static int send_upgrade(Conn *conn, const char *accept) {
  char head[512];
  int written = snprintf(head, sizeof(head),
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(head))
    return -1;
  return send_all(conn, head, (size_t)written);
}

/* The same switching fields as `send_upgrade`, under an HTTP/1.0 status line, so a client that
 * checks only the status code and handshake fields accepts a response its version forbids. */
static int send_http_10_upgrade(Conn *conn, const char *accept) {
  char head[512];
  int written = snprintf(head, sizeof(head),
    "HTTP/1.0 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(head))
    return -1;
  return send_all(conn, head, (size_t)written);
}

static int send_frame(Conn *conn, int fin, unsigned char opcode,
                      const unsigned char *payload, size_t length) {
  unsigned char header[10];
  size_t header_length = 0;
  header[header_length++] = (unsigned char)((fin ? 0x80 : 0x00) | (opcode & 0x0F));
  if (length < 126) {
    header[header_length++] = (unsigned char)length;
  } else if (length <= 65535) {
    header[header_length++] = 126;
    header[header_length++] = (unsigned char)(length >> 8);
    header[header_length++] = (unsigned char)length;
  } else {
    header[header_length++] = 127;
    for (int i = 0; i < 8; i++)
      header[header_length++] = (unsigned char)(length >> (56 - i * 8));
  }
  if (send_all(conn, header, header_length) != 0)
    return -1;
  if (length > 0 && send_all(conn, payload, length) != 0)
    return -1;
  return 0;
}

/* Read one client frame. Client frames are masked; the payload is unmasked into `payload`, which
 * the caller frees. A control frame is checked for FIN and the 125-octet limit. */
static int read_frame(Conn *conn, int *fin, unsigned char *opcode,
                      unsigned char **payload, size_t *length) {
  unsigned char header[2];
  if (read_exact(conn, header, 2) != 0)
    return -1;
  *fin = (header[0] & 0x80) != 0;
  *opcode = header[0] & 0x0F;
  int masked = (header[1] & 0x80) != 0;
  if (!masked)
    return -1;
  size_t declared = header[1] & 0x7F;
  if (declared == 126) {
    unsigned char extended[2];
    if (read_exact(conn, extended, 2) != 0)
      return -1;
    declared = ((size_t)extended[0] << 8) | extended[1];
  } else if (declared == 127) {
    unsigned char extended[8];
    if (read_exact(conn, extended, 8) != 0)
      return -1;
    declared = 0;
    for (int i = 0; i < 8; i++)
      declared = (declared << 8) | extended[i];
  }
  if ((*opcode & 0x08) != 0 && (!*fin || declared > 125))
    return -1;
  unsigned char mask[4];
  if (read_exact(conn, mask, 4) != 0)
    return -1;
  unsigned char *bytes = NULL;
  if (declared > 0) {
    bytes = malloc(declared);
    if (bytes == NULL)
      return -1;
    if (read_exact(conn, bytes, declared) != 0) {
      free(bytes);
      return -1;
    }
    for (size_t i = 0; i < declared; i++)
      bytes[i] ^= mask[i % 4];
  }
  *payload = bytes;
  *length = declared;
  return 0;
}

static int close_payload(unsigned char *out, size_t capacity, int code, const char *reason) {
  size_t reason_length = strlen(reason);
  if (reason_length + 2 > capacity || reason_length + 2 > 125)
    return -1;
  out[0] = (unsigned char)(code >> 8);
  out[1] = (unsigned char)code;
  memcpy(out + 2, reason, reason_length);
  return (int)(reason_length + 2);
}

/* Report the request head and validate the handshake fields. On success `accept` holds the
 * Sec-WebSocket-Accept value. */
static int report_head_and_accept(Conn *conn, const unsigned char *head, size_t length,
                                  char *accept, size_t capacity) {
  (void)conn;
  printf("HEAD ");
  print_hex(head, length);
  printf("\n");
  fflush(stdout);
  char key[256];
  char upgrade[64];
  char connection[256];
  if (field_value(head, length, "Sec-WebSocket-Key", key, sizeof(key)) != 0)
    return -1;
  if (field_value(head, length, "Upgrade", upgrade, sizeof(upgrade)) != 0)
    return -1;
  if (strcasecmp(upgrade, "websocket") != 0)
    return -1;
  if (field_value(head, length, "Connection", connection, sizeof(connection)) != 0)
    return -1;
  int upgrade_token = 0;
  char *save = NULL;
  for (char *token = strtok_r(connection, ",", &save); token != NULL;
       token = strtok_r(NULL, ",", &save)) {
    while (*token == ' ' || *token == '\t')
      token++;
    if (strcasecmp(token, "Upgrade") == 0)
      upgrade_token = 1;
  }
  if (!upgrade_token)
    return -1;
  return accept_key(key, accept, capacity);
}

/* Send the switching response and a valid close frame in one write, so the client reads the close
 * before the carrier is reset. */
static int send_upgrade_and_close(Conn *conn, const char *accept) {
  char head[512];
  int written = snprintf(head, sizeof(head),
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(head))
    return -1;
  unsigned char payload[64];
  int payload_length = close_payload(payload, sizeof(payload), 1000, "bye");
  if (payload_length < 0)
    return -1;
  unsigned char frame[128];
  size_t frame_length = 0;
  frame[frame_length++] = 0x88; /* FIN, close */
  frame[frame_length++] = (unsigned char)payload_length;
  memcpy(frame + frame_length, payload, (size_t)payload_length);
  frame_length += (size_t)payload_length;
  unsigned char combined[1024];
  size_t combined_length = (size_t)written + frame_length;
  if (combined_length > sizeof(combined))
    return -1;
  memcpy(combined, head, (size_t)written);
  memcpy(combined + written, frame, frame_length);
  return send_all(conn, combined, combined_length);
}

static int send_upgrade_and_text(Conn *conn, const char *accept, const char *text) {
  unsigned char frame[256];
  size_t text_length = strlen(text);
  size_t frame_length = 0;
  frame[frame_length++] = 0x81;
  frame[frame_length++] = (unsigned char)text_length;
  memcpy(frame + frame_length, text, text_length);
  frame_length += text_length;
  char head[512];
  int written = snprintf(head, sizeof(head),
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(head))
    return -1;
  unsigned char combined[1024];
  size_t combined_length = (size_t)written + frame_length;
  if (combined_length > sizeof(combined))
    return -1;
  memcpy(combined, head, (size_t)written);
  memcpy(combined + written, frame, frame_length);
  return send_all(conn, combined, combined_length);
}

static int echo_payload(Conn *conn, unsigned char opcode,
                        const unsigned char *payload, size_t length) {
  if (length < 2)
    return send_frame(conn, 1, opcode, payload, length);
  size_t first = length / 2;
  if (send_frame(conn, 0, opcode, payload, first) != 0)
    return -1;
  return send_frame(conn, 1, 0x0, payload + first, length - first);
}

static int read_until_eof(Conn *conn, const char *closed_line) {
  unsigned char scratch[4096];
  while (read_some(conn, scratch, sizeof(scratch)) > 0)
    ;
  if (closed_line != NULL) {
    printf("%s\n", closed_line);
    fflush(stdout);
  }
  return 0;
}

/* Read frames until the client's close frame, answer it, then drain to EOF. Used by the modes
 * that leave the close initiation to the client. */
static int wait_for_client_close(Conn *conn) {
  for (;;) {
    int fin;
    unsigned char opcode;
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, &fin, &opcode, &payload, &length) != 0) {
      free(payload);
      return read_until_eof(conn, "CLOSED");
    }
    if (opcode == 0x8) {
      int status = send_frame(conn, 1, 0x8, payload, length);
      free(payload);
      if (status != 0)
        return 1;
      return read_until_eof(conn, "CLOSED");
    }
    if (opcode == 0x9) {
      if (send_frame(conn, 1, 0xA, payload, length) != 0) {
        free(payload);
        return 1;
      }
    }
    free(payload);
  }
}

/* Client-initiated close with a deterministic withholding barrier.
 *
 * The peer reports the client's masked close, sends a ping liveness probe, and withholds its own
 * close until one byte arrives on standard input. It polls the carrier alongside standard input,
 * so a client that releases the carrier before the answering close is reported as `EARLY-EOF`
 * instead of being waited for: a client still inside the handshake answers the probe with a pong,
 * while one that has already released the carrier presents end of stream. On release it answers
 * with the same close payload and drains to end of stream. */
static int serve_close_barrier(Conn *conn) {
  int fin;
  unsigned char opcode;
  unsigned char *payload = NULL;
  size_t length = 0;
  if (read_frame(conn, &fin, &opcode, &payload, &length) != 0) {
    printf("FRAME-ERROR\n");
    fflush(stdout);
    free(payload);
    return 4;
  }
  if (opcode != 0x8) {
    printf("UNEXPECTED-FRAME\n");
    fflush(stdout);
    free(payload);
    return 4;
  }
  printf("CLOSE %zu", length);
  if (length >= 2)
    printf(" %u", ((unsigned)payload[0] << 8) | (unsigned)payload[1]);
  printf("\n");
  printf("WITHHOLDING\n");
  fflush(stdout);
  if (send_frame(conn, 1, 0x9, (const unsigned char *)"hold", 4) != 0) {
    printf("EARLY-EOF\n");
    fflush(stdout);
    free(payload);
    return 3;
  }
  int pong_reported = 0;
  for (;;) {
    struct pollfd fds[2];
    fds[0].fd = conn->fd;
    fds[0].events = POLLIN;
    fds[1].fd = STDIN_FILENO;
    fds[1].events = POLLIN;
    int ready = poll(fds, 2, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      break;
    }
    if (fds[1].revents & (POLLIN | POLLHUP | POLLERR)) {
      char release[64];
      ssize_t got = read(STDIN_FILENO, release, sizeof(release));
      if (got > 0)
        break;
      printf("HARNESS-EOF\n");
      fflush(stdout);
      free(payload);
      return 5;
    }
    if (fds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
      int probe_fin;
      unsigned char probe_opcode;
      unsigned char *probe_payload = NULL;
      size_t probe_length = 0;
      if (read_frame(conn, &probe_fin, &probe_opcode, &probe_payload, &probe_length) != 0) {
        free(probe_payload);
        printf("EARLY-EOF\n");
        fflush(stdout);
        free(payload);
        return 3;
      }
      free(probe_payload);
      if (!pong_reported && probe_opcode == 0xA) {
        printf("PONG\n");
        fflush(stdout);
        pong_reported = 1;
      }
    }
  }
  if (send_frame(conn, 1, 0x8, payload, length) != 0) {
    printf("EARLY-EOF\n");
    fflush(stdout);
    free(payload);
    return 3;
  }
  free(payload);
  return read_until_eof(conn, "CLOSED");
}

/* A fragmented message whose fragment count exceeds the client's bound: one initial text frame
 * carrying `a`, eight empty non-final continuation frames, then a final continuation carrying
 * `b`. An empty continuation costs no payload byte, so only a frame count can refuse it. The
 * peer then waits for the client's close, so a client that refuses the fragment count is seen at
 * its carrier end, and a client that wrongly accepts the message can still complete the close
 * its caller drives. A failed write after the refusal is not an error here. */
static int serve_fragment_limit(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int broken = 0;
  unsigned char first = 'a';
  if (send_frame(conn, 0, 0x1, &first, 1) != 0)
    broken = 1;
  for (int i = 0; !broken && i < 8; i++) {
    if (send_frame(conn, 0, 0x0, NULL, 0) != 0)
      broken = 1;
  }
  if (!broken) {
    unsigned char last = 'b';
    if (send_frame(conn, 1, 0x0, &last, 1) != 0)
      broken = 1;
  }
  return wait_for_client_close(conn);
}

/* One binary message split into 16384 one-byte fragments: the initial binary frame, 16382
 * non-final continuations, and one final continuation. Fragment `i` carries the octet
 * `i mod 256`, so the joined message is the deterministic sequence 0, 1, ..., 255, 0, ... */
static int serve_many_fragments(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  unsigned char octet = 0;
  if (send_frame(conn, 0, 0x2, &octet, 1) != 0)
    return 1;
  for (unsigned i = 1; i < 16383; i++) {
    octet = (unsigned char)(i % 256);
    if (send_frame(conn, 0, 0x0, &octet, 1) != 0)
      return 1;
  }
  octet = (unsigned char)(16383 % 256);
  if (send_frame(conn, 1, 0x0, &octet, 1) != 0)
    return 1;
  return wait_for_client_close(conn);
}

/* One non-final text frame and only the header of a final continuation that announces one
 * payload octet. The write side is then half-closed, so a client that waits for the payload to
 * decode the frame sees end of input inside the message, while a client that bounds the fragment
 * count from the header refuses before the payload is read. The peer keeps reading towards the
 * client's release so a refusal is observed at the carrier end rather than waited for. */
static int serve_fragment_header_limit(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  unsigned char first = 'a';
  if (send_frame(conn, 0, 0x1, &first, 1) != 0)
    return 1;
  unsigned char header[2] = {0x80, 0x01}; /* FIN continuation, one announced payload octet */
  if (send_all(conn, header, sizeof(header)) != 0)
    return 1;
  if (conn->ssl != NULL) {
    /* The scenario runs over the plain loopback carrier; a TLS half-close would complicate the
     * session shutdown this mode does not need. */
    fprintf(stderr, "peer: fragment-header-limit expects a plain carrier\n");
    return 1;
  }
  if (shutdown(conn->fd, SHUT_WR) != 0)
    return 1;
  return read_until_eof(conn, "CLOSED");
}

/* The 101 and four zero-length data frames leave in one write: an initial non-final empty text
 * frame, two empty non-final continuations, and one final empty continuation. Each frame is two
 * header octets and complete at that extent, so no payload arrives at all and only the frame
 * count can bound the sequence. The peer then waits for the client's close, so a client that
 * refuses the count is observed at its carrier end, and one that accepts the empty message can
 * still complete the close its caller drives. */
static int serve_empty_fragments(Conn *conn, const char *accept) {
  static const unsigned char frames[4][2] = {
    {0x01, 0x00}, /* non-final empty text */
    {0x00, 0x00}, /* non-final empty continuation */
    {0x00, 0x00},
    {0x80, 0x00}, /* final empty continuation */
  };
  char head[512];
  int written = snprintf(head, sizeof(head),
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(head))
    return 1;
  unsigned char combined[1024];
  size_t combined_length = (size_t)written + sizeof(frames);
  if (combined_length > sizeof(combined))
    return 1;
  memcpy(combined, head, (size_t)written);
  memcpy(combined + written, frames, sizeof(frames));
  if (send_all(conn, combined, combined_length) != 0)
    return 1;
  return wait_for_client_close(conn);
}

/* Read the client's close, then send an initial text frame `a` and four empty continuations
 * (five data frames counting the initial one) before the peer's close response. The frames are
 * valid on the wire; only the count exceeds a four-fragment bound. A client that refuses on the
 * fourth continuation releases early, so a failed later write is not an error and the drain still
 * reports the observed release. */
static int serve_close_fragment_limit(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int fin;
  unsigned char opcode;
  unsigned char *payload = NULL;
  size_t length = 0;
  if (read_frame(conn, &fin, &opcode, &payload, &length) != 0 || opcode != 0x8) {
    free(payload);
    return 1;
  }
  free(payload);
  int broken = 0;
  unsigned char first = 'a';
  if (send_frame(conn, 0, 0x1, &first, 1) != 0)
    broken = 1;
  for (int i = 0; !broken && i < 4; i++) {
    if (send_frame(conn, 0, 0x0, NULL, 0) != 0)
      broken = 1;
  }
  if (!broken) {
    unsigned char close[2] = {0x03, 0xE8}; /* 1000 */
    if (send_frame(conn, 1, 0x8, close, sizeof(close)) != 0)
      broken = 1;
  }
  (void)broken;
  return read_until_eof(conn, "CLOSED");
}

/* Read the client's close, then send a valid fragmented text message of five payload octets in
 * two frames, each no larger than a four-octet message bound, before the peer's close response.
 * Only cumulative accounting can refuse it. */
static int serve_close_byte_limit(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int fin;
  unsigned char opcode;
  unsigned char *payload = NULL;
  size_t length = 0;
  if (read_frame(conn, &fin, &opcode, &payload, &length) != 0 || opcode != 0x8) {
    free(payload);
    return 1;
  }
  free(payload);
  static const unsigned char head[2] = {'a', 'b'};
  static const unsigned char tail[3] = {'c', 'd', 'e'};
  int broken = 0;
  if (send_frame(conn, 0, 0x1, head, sizeof(head)) != 0)
    broken = 1;
  if (!broken && send_frame(conn, 1, 0x0, tail, sizeof(tail)) != 0)
    broken = 1;
  if (!broken) {
    unsigned char close[2] = {0x03, 0xE8}; /* 1000 */
    if (send_frame(conn, 1, 0x8, close, sizeof(close)) != 0)
      broken = 1;
  }
  (void)broken;
  return read_until_eof(conn, "CLOSED");
}

/* Read the client's close, then answer it with a fragmented text message whose joined bytes are
 * invalid UTF-8 and a valid close frame in one write. The first fragment is the non-final text
 * frame carrying the leading octet 0xE2, and the final continuation carries 0x28; neither
 * fragment is invalid on its own, so only validation of the joined message refuses it. The close
 * frame follows in the same write so a client that skips the joined validation still ends at the
 * answering close instead of waiting for one that never arrives. */
static int serve_close_invalid_utf8(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int fin;
  unsigned char opcode;
  unsigned char *payload = NULL;
  size_t length = 0;
  if (read_frame(conn, &fin, &opcode, &payload, &length) != 0 || opcode != 0x8) {
    free(payload);
    return 1;
  }
  free(payload);
  static const unsigned char frames[] = {
    0x01, 0x01, 0xE2,       /* non-final text, the leading UTF-8 octet of a three-octet sequence */
    0x80, 0x01, 0x28,       /* final continuation, a continuation octet where one is required */
    0x88, 0x02, 0x03, 0xE8, /* the peer's close, code 1000 */
  };
  if (send_all(conn, frames, sizeof(frames)) != 0)
    return 1;
  return read_until_eof(conn, "CLOSED");
}

/* One 4096-octet binary frame of the deterministic sequence `i mod 256`, sent over the TLS
 * carrier so the client's one-octet receive chunk drives many small reads. */
static int serve_many_small_reads(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  unsigned char payload[4096];
  for (size_t i = 0; i < sizeof(payload); i++)
    payload[i] = (unsigned char)(i % 256);
  if (send_frame(conn, 1, 0x2, payload, sizeof(payload)) != 0)
    return 1;
  return wait_for_client_close(conn);
}

/* Append one complete small frame to a buffer. The payload must be below the extended-length
 * boundary. Returns the new length, or 0 when the frame does not fit. */
static size_t append_small_frame(unsigned char *out, size_t used, size_t capacity,
                                 int fin, unsigned char opcode,
                                 const unsigned char *payload, size_t length) {
  if (length >= 126 || used + 2 + length > capacity)
    return 0;
  out[used++] = (unsigned char)((fin ? 0x80 : 0x00) | (opcode & 0x0F));
  out[used++] = (unsigned char)length;
  if (length > 0) {
    memcpy(out + used, payload, length);
    used += length;
  }
  return used;
}

/* The 101 response and 48 complete small frames leave in one write, so the client's transport
 * can deliver several frames in a single read. Frame `i` is text `text-<i>` when `i` is even and
 * a three-octet binary frame {i mod 256, (i + 1) mod 256, 0x5A} when it is odd. The peer then
 * answers the client's close and reports the carrier's release. */
#define COALESCED_FRAME_COUNT 48

static int serve_coalesced_frames(Conn *conn, const char *accept) {
  unsigned char combined[4096];
  char head[512];
  int written = snprintf(head, sizeof(head),
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= sizeof(head))
    return -1;
  memcpy(combined, head, (size_t)written);
  size_t used = (size_t)written;
  for (int i = 0; i < COALESCED_FRAME_COUNT; i++) {
    if (i % 2 == 0) {
      char text[32];
      int text_length = snprintf(text, sizeof(text), "text-%d", i);
      if (text_length <= 0 || (size_t)text_length >= sizeof(text))
        return -1;
      used = append_small_frame(combined, used, sizeof(combined), 1, 0x1,
                                (const unsigned char *)text, (size_t)text_length);
    } else {
      unsigned char payload[3] = {
        (unsigned char)(i % 256), (unsigned char)((i + 1) % 256), 0x5A};
      used = append_small_frame(combined, used, sizeof(combined), 1, 0x2,
                                payload, sizeof(payload));
    }
    if (used == 0)
      return -1;
  }
  if (send_all(conn, combined, used) != 0)
    return 1;
  return wait_for_client_close(conn);
}

/* Send the deterministic 16384-octet stream `i mod 256` as two binary messages: the first 10000
 * octets in a 6000-octet non-final binary frame and a 4000-octet final continuation, the
 * remaining 6384 octets in one final binary frame, then wait for the client's close. */
static int serve_socket_read(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  unsigned char payload[16384];
  for (size_t i = 0; i < sizeof(payload); i++)
    payload[i] = (unsigned char)(i % 256);
  if (send_frame(conn, 0, 0x2, payload, 6000) != 0)
    return 1;
  if (send_frame(conn, 1, 0x0, payload + 6000, 4000) != 0)
    return 1;
  if (send_frame(conn, 1, 0x2, payload + 10000, sizeof(payload) - 10000) != 0)
    return 1;
  return wait_for_client_close(conn);
}

/* Append one frame's payload to the growing message accumulator. Returns 0 on success. */
static int append_payload(unsigned char **buffer, size_t *capacity, size_t *used,
                          const unsigned char *payload, size_t length) {
  if (length == 0)
    return 0;
  if (*used + length > *capacity) {
    size_t next = *capacity == 0 ? 4096 : *capacity;
    while (next < *used + length) {
      if (next > (size_t)-1 / 2)
        return -1;
      next *= 2;
    }
    unsigned char *grown = realloc(*buffer, next);
    if (grown == NULL)
      return -1;
    *buffer = grown;
    *capacity = next;
  }
  memcpy(*buffer + *used, payload, length);
  *used += length;
  return 0;
}

/* Read the client's data messages. The first frame of each message must be binary and every
 * continuation must be opcode 0x0; each octet is validated against the stream-wide pattern
 * `i mod 256`, whose offset spans message boundaries. A completed message reports `MSG <length>`
 * and the accumulator resets. An unexpected opcode or pattern mismatch prints a failure row and
 * ends the peer nonzero; the client's close frame is echoed and followed by a drain to CLOSED. */
static int serve_socket_write(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  unsigned char *message = NULL;
  size_t capacity = 0;
  size_t used = 0;
  size_t offset = 0;
  int in_message = 0;
  for (;;) {
    int fin;
    unsigned char opcode;
    unsigned char *payload = NULL;
    size_t length = 0;
    if (read_frame(conn, &fin, &opcode, &payload, &length) != 0) {
      free(payload);
      free(message);
      return read_until_eof(conn, "CLOSED");
    }
    if (opcode == 0x8) {
      int status = send_frame(conn, 1, 0x8, payload, length);
      free(payload);
      free(message);
      if (status != 0)
        return 1;
      return read_until_eof(conn, "CLOSED");
    }
    if (opcode == 0x9) {
      if (send_frame(conn, 1, 0xA, payload, length) != 0) {
        free(payload);
        free(message);
        return 1;
      }
      free(payload);
      continue;
    }
    if (opcode == 0xA) {
      free(payload);
      continue;
    }
    int ok_opcode = in_message ? opcode == 0x0 : opcode == 0x2;
    if (!ok_opcode) {
      printf("UNEXPECTED-OPCODE\n");
      fflush(stdout);
      free(payload);
      free(message);
      return 4;
    }
    for (size_t i = 0; i < length; i++) {
      if (payload[i] != (unsigned char)((offset + i) % 256)) {
        printf("PATTERN-MISMATCH\n");
        fflush(stdout);
        free(payload);
        free(message);
        return 4;
      }
    }
    if (append_payload(&message, &capacity, &used, payload, length) != 0) {
      free(payload);
      free(message);
      return 1;
    }
    offset += length;
    in_message = 1;
    if (fin) {
      printf("MSG %zu\n", used);
      fflush(stdout);
      used = 0;
      in_message = 0;
    }
    free(payload);
  }
}

static int serve_ws(Conn *conn, const char *mode, const unsigned char *head, size_t head_length) {
  char accept[64];
  if (report_head_and_accept(conn, head, head_length, accept, sizeof(accept)) != 0) {
    fprintf(stderr, "peer: the client request is not a websocket upgrade\n");
    return 1;
  }

  if (strcmp(mode, "valid") == 0) {
    if (send_upgrade_and_text(conn, accept, "prefetched") != 0)
      return 1;
    return wait_for_client_close(conn);
  }

  if (strcmp(mode, "bad-accept") == 0) {
    if (send_upgrade(conn, "not-the-key") != 0)
      return 1;
    return read_until_eof(conn, "CLOSED");
  }

  if (strcmp(mode, "http-version-10") == 0) {
    if (send_http_10_upgrade(conn, accept) != 0)
      return 1;
    return read_until_eof(conn, "CLOSED");
  }

  if (strcmp(mode, "deadline") == 0 || strcmp(mode, "stop") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    printf("READY\n");
    fflush(stdout);
    return read_until_eof(conn, "CLOSED");
  }

  if (strcmp(mode, "oversized") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    unsigned char header[2] = {0x81, 0x40}; /* text, FIN, announced length 64 */
    if (send_all(conn, header, 2) != 0)
      return 1;
    return read_until_eof(conn, "CLOSED");
  }

  if (strcmp(mode, "fragment-limit") == 0)
    return serve_fragment_limit(conn, accept);

  if (strcmp(mode, "fragment-header-limit") == 0)
    return serve_fragment_header_limit(conn, accept);

  if (strcmp(mode, "empty-fragments") == 0)
    return serve_empty_fragments(conn, accept);

  if (strcmp(mode, "close-fragment-limit") == 0)
    return serve_close_fragment_limit(conn, accept);

  if (strcmp(mode, "close-byte-limit") == 0)
    return serve_close_byte_limit(conn, accept);

  if (strcmp(mode, "close-invalid-utf8") == 0)
    return serve_close_invalid_utf8(conn, accept);

  if (strcmp(mode, "many-small-reads") == 0)
    return serve_many_small_reads(conn, accept);

  if (strcmp(mode, "many-fragments") == 0)
    return serve_many_fragments(conn, accept);

  if (strcmp(mode, "coalesced-frames") == 0)
    return serve_coalesced_frames(conn, accept);

  if (strcmp(mode, "socket-read") == 0)
    return serve_socket_read(conn, accept);

  if (strcmp(mode, "socket-write") == 0)
    return serve_socket_write(conn, accept);

  if (strcmp(mode, "bad-utf8") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    unsigned char first = 0xC3;
    unsigned char second = 0x28;
    if (send_frame(conn, 0, 0x1, &first, 1) != 0)
      return 1;
    if (send_frame(conn, 1, 0x0, &second, 1) != 0)
      return 1;
    return read_until_eof(conn, "CLOSED");
  }

  if (strcmp(mode, "disconnect") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    unsigned char header[2] = {0x81, 0x0A}; /* text, FIN, announced length 10 */
    unsigned char partial[3] = {'p', 'a', 'r'};
    if (send_all(conn, header, 2) != 0)
      return 1;
    if (send_all(conn, partial, 3) != 0)
      return 1;
    return 0;
  }

  if (strcmp(mode, "close-reply-reset") == 0) {
    if (send_upgrade_and_close(conn, accept) != 0)
      return 1;
    printf("UPGRADED\n");
    fflush(stdout);
    char release[64];
    ssize_t got;
    do {
      got = read(STDIN_FILENO, release, sizeof(release));
    } while (got < 0 && errno == EINTR);
    if (got <= 0) {
      printf("HARNESS-EOF\n");
      fflush(stdout);
      return 5;
    }
    struct linger abortive;
    abortive.l_onoff = 1;
    abortive.l_linger = 0;
    if (setsockopt(conn->fd, SOL_SOCKET, SO_LINGER, &abortive,
                   sizeof(abortive)) != 0) {
      perror("peer: SO_LINGER");
      return 1;
    }
    close(conn->fd);
    conn->fd = -1;
    printf("RESET\n");
    fflush(stdout);
    return 0;
  }

  if (strcmp(mode, "close") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    unsigned char payload[64];
    int payload_length = close_payload(payload, sizeof(payload), 1000, "bye");
    if (payload_length < 0)
      return 1;
    if (send_frame(conn, 1, 0x8, payload, (size_t)payload_length) != 0)
      return 1;
    return read_until_eof(conn, "CLOSED");
  }

  if (strcmp(mode, "close-barrier") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    printf("UPGRADED\n");
    fflush(stdout);
    return serve_close_barrier(conn);
  }

  if (strcmp(mode, "ping-pong") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    unsigned char probe[5] = {'p', 'r', 'o', 'b', 'e'};
    if (send_frame(conn, 1, 0x9, probe, sizeof(probe)) != 0)
      return 1;
    for (;;) {
      int fin;
      unsigned char opcode;
      unsigned char *payload = NULL;
      size_t length = 0;
      if (read_frame(conn, &fin, &opcode, &payload, &length) != 0) {
        free(payload);
        return 1;
      }
      if (opcode == 0xA && length == sizeof(probe) &&
          memcmp(payload, probe, sizeof(probe)) == 0) {
        free(payload);
        printf("PONG\n");
        fflush(stdout);
        return send_frame(conn, 1, 0x1, (const unsigned char *)"pong-ok", 7) == 0
          ? wait_for_client_close(conn) : 1;
      }
      if (opcode == 0x8) {
        if (send_frame(conn, 1, 0x8, payload, length) != 0) {
          free(payload);
          return 1;
        }
        free(payload);
        return read_until_eof(conn, "CLOSED");
      }
      free(payload);
    }
  }

  if (strcmp(mode, "echo") == 0) {
    if (send_upgrade(conn, accept) != 0)
      return 1;
    for (;;) {
      int fin;
      unsigned char opcode;
      unsigned char *payload = NULL;
      size_t length = 0;
      if (read_frame(conn, &fin, &opcode, &payload, &length) != 0) {
        free(payload);
        return read_until_eof(conn, "CLOSED");
      }
      if (opcode == 0x1 || opcode == 0x2) {
        if (echo_payload(conn, opcode, payload, length) != 0) {
          free(payload);
          return 1;
        }
      } else if (opcode == 0x9) {
        if (send_frame(conn, 1, 0xA, payload, length) != 0) {
          free(payload);
          return 1;
        }
      } else if (opcode == 0x8) {
        if (send_frame(conn, 1, 0x8, payload, length) != 0) {
          free(payload);
          return 1;
        }
        free(payload);
        return read_until_eof(conn, "CLOSED");
      }
      free(payload);
    }
  }

  fprintf(stderr, "peer: unknown websocket mode %s\n", mode);
  return 1;
}

static int serve_http(Conn *conn, const unsigned char *head, size_t head_length, int keep_alive) {
  printf("HEAD ");
  print_hex(head, head_length);
  printf("\n");
  fflush(stdout);
  const char *response = keep_alive
    ? "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
    : "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
  if (send_all(conn, response, strlen(response)) != 0)
    return 1;
  return read_until_eof(conn, "CLOSED");
}

static int make_listener(int *port) {
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("peer: socket");
    return -1;
  }
  int enabled = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));
  struct sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof(address)) != 0) {
    perror("peer: bind");
    close(listener);
    return -1;
  }
  socklen_t length = sizeof(address);
  if (getsockname(listener, (struct sockaddr *)&address, &length) != 0) {
    perror("peer: getsockname");
    close(listener);
    return -1;
  }
  if (listen(listener, 1) != 0) {
    perror("peer: listen");
    close(listener);
    return -1;
  }
  *port = (int)ntohs(address.sin_port);
  return listener;
}

static int tls_accept(Conn *conn, const char *cert, const char *key) {
  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL)
    return -1;
  SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION);
  if (SSL_CTX_use_certificate_file(context, cert, SSL_FILETYPE_PEM) != 1 ||
      SSL_CTX_use_PrivateKey_file(context, key, SSL_FILETYPE_PEM) != 1) {
    SSL_CTX_free(context);
    return -1;
  }
  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    SSL_CTX_free(context);
    return -1;
  }
  SSL_set_fd(ssl, conn->fd);
  if (SSL_accept(ssl) != 1) {
    SSL_free(ssl);
    SSL_CTX_free(context);
    return -1;
  }
  conn->ssl = ssl;
  return 0;
}

int main(int argc, char **argv) {
  if (argc < 2) {
    fprintf(stderr, "usage: %s <mode> [--cert <pem> --key <pem>]\n", argv[0]);
    return 2;
  }
  const char *mode = argv[1];
  const char *cert = NULL;
  const char *key = NULL;
  for (int i = 2; i + 1 < argc; i += 2) {
    if (strcmp(argv[i], "--cert") == 0)
      cert = argv[i + 1];
    else if (strcmp(argv[i], "--key") == 0)
      key = argv[i + 1];
  }
  signal(SIGPIPE, SIG_IGN);
  if (cert != NULL || key != NULL) {
    if (cert == NULL || key == NULL) {
      fprintf(stderr, "peer: --cert and --key go together\n");
      return 2;
    }
  }
  if (strcmp(mode, "wss-echo") == 0 && (cert == NULL || key == NULL)) {
    fprintf(stderr, "peer: wss-echo requires --cert and --key\n");
    return 2;
  }

  int port = 0;
  int listener = make_listener(&port);
  if (listener < 0)
    return 1;
  printf("PORT %d\n", port);
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  close(listener);
  if (client < 0) {
    perror("peer: accept");
    return 1;
  }

  Conn conn = {.fd = client, .ssl = NULL};
  if (cert != NULL && key != NULL) {
    if (tls_accept(&conn, cert, key) != 0) {
      fprintf(stderr, "peer: TLS handshake failed\n");
      close(client);
      return 1;
    }
  }

  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  if (read_head(&conn, head, sizeof(head), &head_length) != 0) {
    fprintf(stderr, "peer: the request head did not arrive\n");
    return 1;
  }

  int status;
  if (strcmp(mode, "http-response") == 0)
    status = serve_http(&conn, head, head_length, 0);
  else if (strcmp(mode, "http-keepalive") == 0)
    status = serve_http(&conn, head, head_length, 1);
  else if (strcmp(mode, "wss-echo") == 0)
    status = serve_ws(&conn, "echo", head, head_length);
  else
    status = serve_ws(&conn, mode, head, head_length);

  if (conn.ssl != NULL) {
    SSL_shutdown(conn.ssl);
    SSL_free(conn.ssl);
  }
  if (conn.fd >= 0)
    close(conn.fd);
  return status;
}
