/*
 * Loopback RFC 6455 fixture peer for the WebSocket client shape bench.
 *
 * Binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection, validates the
 * client's RFC 6455 upgrade head, answers with a 101, and runs the script named by argv[1].
 *
 * Modes:
 *   echo               echo client text/binary data frames as server frames; reply to client
 *                      ping with pong; print PONG <hex> for a client pong; echo close; print
 *                      CLOSED on clean close and carrier EOF
 *   coalesced          send the 101, 48 complete data frames and a ping frame in one write,
 *                      then echo data, answer pings, print PONG <hex> for the client pong, echo
 *                      close, and report CLOSED
 *   keepalive          print KEEPALIVE-PING <hex> on a client ping, reply with pong and a
 *                      `keepalive-ack` text frame, then await close and echo it
 *   peer-close-full    send one text frame followed by a close frame (1008 policy-full), then
 *                      read the client close echo and report CLOSED
 *   withhold-close     print CLIENT-CLOSE <hex> on the client close and withhold the close
 *                      answer until the carrier ends, then report CLOSED
 *   stop-before-close  read the client close without sending anything; print
 *                      CLOSE-ONLY <n> for the frames observed before close, echo close, and
 *                      report CLOSED
 *
 * Every mode validates client frame masking, reserved bits, control-frame bounds and opcodes,
 * printing machine-readable FRAME-ERROR or HEAD-ERROR rows on refusal. The peer never binds a
 * public interface and reaches no external service.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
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
#define FRAME_CAP (1u << 20)
#define WS_GUID "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

typedef struct {
  int fd;
} Conn;

typedef struct {
  int fin;
  unsigned char opcode;
  unsigned char *payload;
  size_t length;
} ClientFrame;

static int send_all(Conn *conn, const void *data, size_t length) {
  const unsigned char *bytes = data;
  while (length > 0) {
    ssize_t sent = send(conn->fd, bytes, length, MSG_NOSIGNAL);
    if (sent <= 0) {
      if (sent < 0 && errno == EINTR)
        continue;
      return -1;
    }
    bytes += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static int read_some(Conn *conn, void *buffer, size_t capacity) {
  for (;;) {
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

/* Minimal SHA-1 so the peer computes Sec-WebSocket-Accept without OpenSSL. */
typedef struct {
  uint32_t h[5];
  uint64_t length_bits;
  unsigned char block[64];
  size_t used;
} Sha1;

static uint32_t rol32(uint32_t value, int shift) {
  return (value << shift) | (value >> (32 - shift));
}

static void sha1_compress(Sha1 *ctx, const unsigned char *block) {
  uint32_t w[80];
  for (int i = 0; i < 16; i++) {
    w[i] = ((uint32_t)block[i * 4] << 24) | ((uint32_t)block[i * 4 + 1] << 16) |
           ((uint32_t)block[i * 4 + 2] << 8) | (uint32_t)block[i * 4 + 3];
  }
  for (int i = 16; i < 80; i++)
    w[i] = rol32(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
  uint32_t a = ctx->h[0], b = ctx->h[1], c = ctx->h[2], d = ctx->h[3], e = ctx->h[4];
  for (int i = 0; i < 80; i++) {
    uint32_t f, k;
    if (i < 20) {
      f = (b & c) | ((~b) & d);
      k = 0x5A827999u;
    } else if (i < 40) {
      f = b ^ c ^ d;
      k = 0x6ED9EBA1u;
    } else if (i < 60) {
      f = (b & c) | (b & d) | (c & d);
      k = 0x8F1BBCDCu;
    } else {
      f = b ^ c ^ d;
      k = 0xCA62C1D6u;
    }
    uint32_t temp = rol32(a, 5) + f + e + k + w[i];
    e = d;
    d = c;
    c = rol32(b, 30);
    b = a;
    a = temp;
  }
  ctx->h[0] += a;
  ctx->h[1] += b;
  ctx->h[2] += c;
  ctx->h[3] += d;
  ctx->h[4] += e;
}

static void sha1_init(Sha1 *ctx) {
  ctx->h[0] = 0x67452301u;
  ctx->h[1] = 0xEFCDAB89u;
  ctx->h[2] = 0x98BADCFEu;
  ctx->h[3] = 0x10325476u;
  ctx->h[4] = 0xC3D2E1F0u;
  ctx->length_bits = 0;
  ctx->used = 0;
}

static void sha1_update(Sha1 *ctx, const unsigned char *data, size_t length) {
  while (length > 0) {
    size_t take = 64 - ctx->used;
    if (take > length)
      take = length;
    memcpy(ctx->block + ctx->used, data, take);
    ctx->used += take;
    data += take;
    length -= take;
    if (ctx->used == 64) {
      sha1_compress(ctx, ctx->block);
      ctx->length_bits += 512;
      ctx->used = 0;
    }
  }
}

static void sha1_final(Sha1 *ctx, unsigned char digest[20]) {
  uint64_t bits = ctx->length_bits + (uint64_t)ctx->used * 8;
  unsigned char padding[64];
  memset(padding, 0, sizeof(padding));
  padding[0] = 0x80;
  size_t pad_length = ctx->used < 56 ? 56 - ctx->used : 120 - ctx->used;
  sha1_update(ctx, padding, pad_length);
  unsigned char length_bytes[8];
  for (int i = 0; i < 8; i++)
    length_bytes[i] = (unsigned char)(bits >> (56 - i * 8));
  sha1_update(ctx, length_bytes, 8);
  for (int i = 0; i < 5; i++) {
    digest[i * 4] = (unsigned char)(ctx->h[i] >> 24);
    digest[i * 4 + 1] = (unsigned char)(ctx->h[i] >> 16);
    digest[i * 4 + 2] = (unsigned char)(ctx->h[i] >> 8);
    digest[i * 4 + 3] = (unsigned char)ctx->h[i];
  }
}

static const char b64_table[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

static void base64_encode(const unsigned char *input, size_t length, char *out) {
  size_t o = 0, i = 0;
  while (i + 3 <= length) {
    uint32_t v = ((uint32_t)input[i] << 16) | ((uint32_t)input[i + 1] << 8) | input[i + 2];
    out[o++] = b64_table[(v >> 18) & 63];
    out[o++] = b64_table[(v >> 12) & 63];
    out[o++] = b64_table[(v >> 6) & 63];
    out[o++] = b64_table[v & 63];
    i += 3;
  }
  if (i + 1 == length) {
    uint32_t v = (uint32_t)input[i] << 16;
    out[o++] = b64_table[(v >> 18) & 63];
    out[o++] = b64_table[(v >> 12) & 63];
    out[o++] = '=';
    out[o++] = '=';
  } else if (i + 2 == length) {
    uint32_t v = ((uint32_t)input[i] << 16) | ((uint32_t)input[i + 1] << 8);
    out[o++] = b64_table[(v >> 18) & 63];
    out[o++] = b64_table[(v >> 12) & 63];
    out[o++] = b64_table[(v >> 6) & 63];
    out[o++] = '=';
  }
  out[o] = '\0';
}

static int accept_key(const char *key, char *out, size_t capacity) {
  char material[512];
  int written = snprintf(material, sizeof(material), "%s%s", key, WS_GUID);
  if (written <= 0 || (size_t)written >= sizeof(material))
    return -1;
  Sha1 sha;
  unsigned char digest[20];
  sha1_init(&sha);
  sha1_update(&sha, (const unsigned char *)material, (size_t)written);
  sha1_final(&sha, digest);
  if (capacity < 29)
    return -1;
  base64_encode(digest, sizeof(digest), out);
  return 0;
}

static void print_hex(const unsigned char *bytes, size_t length) {
  for (size_t i = 0; i < length; i++)
    printf("%02x", bytes[i]);
}

static int switching_head(const char *accept, char *head, size_t capacity) {
  int written = snprintf(head, capacity,
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Accept: %s\r\n\r\n",
    accept);
  if (written <= 0 || (size_t)written >= capacity)
    return -1;
  return written;
}

static int send_upgrade(Conn *conn, const char *accept) {
  char head[512];
  int written = switching_head(accept, head, sizeof(head));
  if (written < 0)
    return -1;
  return send_all(conn, head, (size_t)written);
}

static int send_server_frame(Conn *conn, int fin, unsigned char opcode,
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

static int frame_error(const char *detail) {
  printf("FRAME-ERROR %s\n", detail);
  fflush(stdout);
  return -1;
}

/* Read one client frame. Returns 1 for a frame, 0 for a clean end of carrier at a frame boundary,
 * and -1 for a malformed or truncated frame after printing FRAME-ERROR. */
static int read_client_frame(Conn *conn, ClientFrame *out) {
  out->fin = 0;
  out->opcode = 0;
  out->payload = NULL;
  out->length = 0;
  unsigned char header[2];
  size_t got = 0;
  while (got < 2) {
    int received = read_some(conn, header + got, 2 - got);
    if (received <= 0) {
      if (got == 0)
        return 0;
      frame_error("truncated header");
      return -1;
    }
    got += (size_t)received;
  }
  if ((header[0] & 0x70) != 0) {
    frame_error("reserved bits set");
    return -1;
  }
  int fin = (header[0] & 0x80) != 0;
  unsigned char opcode = header[0] & 0x0F;
  int masked = (header[1] & 0x80) != 0;
  if (!masked) {
    frame_error("client frame unmasked");
    return -1;
  }
  size_t declared = header[1] & 0x7F;
  if (declared == 126) {
    unsigned char extended[2];
    if (read_exact(conn, extended, 2) != 0) {
      frame_error("truncated extended length");
      return -1;
    }
    declared = ((size_t)extended[0] << 8) | extended[1];
  } else if (declared == 127) {
    unsigned char extended[8];
    if (read_exact(conn, extended, 8) != 0) {
      frame_error("truncated extended length");
      return -1;
    }
    declared = 0;
    for (int i = 0; i < 8; i++)
      declared = (declared << 8) | extended[i];
  }
  if ((opcode & 0x08) != 0 && (!fin || declared > 125)) {
    frame_error("malformed control frame");
    return -1;
  }
  if (opcode > 0x0A) {
    frame_error("unexpected opcode");
    return -1;
  }
  if (declared > FRAME_CAP) {
    frame_error("declared payload exceeds peer cap");
    return -1;
  }
  unsigned char mask[4];
  if (read_exact(conn, mask, 4) != 0) {
    frame_error("truncated mask");
    return -1;
  }
  unsigned char *payload = NULL;
  if (declared > 0) {
    payload = malloc(declared);
    if (payload == NULL) {
      frame_error("allocation failed");
      return -1;
    }
    if (read_exact(conn, payload, declared) != 0) {
      free(payload);
      frame_error("truncated payload");
      return -1;
    }
    for (size_t i = 0; i < declared; i++)
      payload[i] ^= mask[i % 4];
  }
  out->fin = fin;
  out->opcode = opcode;
  out->payload = payload;
  out->length = declared;
  return 1;
}

static void drain_to_eof(Conn *conn) {
  unsigned char scratch[4096];
  for (;;) {
    int received = read_some(conn, scratch, sizeof(scratch));
    if (received <= 0)
      break;
  }
}

/* Report the client head validation and compute the accept value. */
static int validate_head(const unsigned char *head, size_t length, char *accept,
                         size_t capacity) {
  char key[256], upgrade[64], connection[256];
  if (field_value(head, length, "Sec-WebSocket-Key", key, sizeof(key)) != 0) {
    printf("HEAD-ERROR missing Sec-WebSocket-Key\n");
    fflush(stdout);
    return -1;
  }
  if (field_value(head, length, "Upgrade", upgrade, sizeof(upgrade)) != 0 ||
      strcasecmp(upgrade, "websocket") != 0) {
    printf("HEAD-ERROR Upgrade is not websocket\n");
    fflush(stdout);
    return -1;
  }
  if (field_value(head, length, "Connection", connection, sizeof(connection)) != 0) {
    printf("HEAD-ERROR missing Connection\n");
    fflush(stdout);
    return -1;
  }
  int upgrade_token = 0;
  char *save = NULL;
  for (char *token = strtok_r(connection, ",", &save); token != NULL;
       token = strtok_r(NULL, ",", &save)) {
    while (*token == ' ' || *token == '\t')
      token++;
    if (strcasecmp(token, "Upgrade") == 0)
      upgrade_token = 1;
  }
  if (!upgrade_token) {
    printf("HEAD-ERROR Connection does not name Upgrade\n");
    fflush(stdout);
    return -1;
  }
  if (accept_key(key, accept, capacity) != 0) {
    printf("HEAD-ERROR accept computation failed\n");
    fflush(stdout);
    return -1;
  }
  return 0;
}

static int make_listener(int *port) {
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0)
    return -1;
  int enabled = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));
  struct sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof(address)) != 0) {
    close(listener);
    return -1;
  }
  socklen_t length = sizeof(address);
  if (getsockname(listener, (struct sockaddr *)&address, &length) != 0) {
    close(listener);
    return -1;
  }
  if (listen(listener, 1) != 0) {
    close(listener);
    return -1;
  }
  *port = (int)ntohs(address.sin_port);
  return listener;
}

static int emit_frame_row(const ClientFrame *frame) {
  if (frame->opcode == 0x1 || frame->opcode == 0x2) {
    if (!frame->fin) {
      frame_error("fragmented data frame");
      return -1;
    }
    printf("FRAME %c ", frame->opcode == 0x1 ? 'T' : 'B');
    print_hex(frame->payload ? frame->payload : (const unsigned char *)"", frame->length);
    printf("\n");
  } else if (frame->opcode == 0x9) {
    printf("PING ");
    print_hex(frame->payload ? frame->payload : (const unsigned char *)"", frame->length);
    printf("\n");
  } else if (frame->opcode == 0xA) {
    printf("PONG ");
    print_hex(frame->payload ? frame->payload : (const unsigned char *)"", frame->length);
    printf("\n");
  } else if (frame->opcode == 0x8) {
    printf("CLOSE ");
    print_hex(frame->payload ? frame->payload : (const unsigned char *)"", frame->length);
    printf("\n");
  } else if (frame->opcode == 0x0) {
    frame_error("unexpected continuation frame");
    return -1;
  } else {
    frame_error("unexpected opcode");
    return -1;
  }
  fflush(stdout);
  return 0;
}

static int serve_echo(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int close_seen = 0;
  for (;;) {
    ClientFrame frame;
    int status = read_client_frame(conn, &frame);
    if (status == 0) {
      printf("%s\n", close_seen ? "CLOSED" : "EOF-NO-CLOSE");
      fflush(stdout);
      return close_seen ? 0 : 2;
    }
    if (status < 0)
      return 3;
    if (emit_frame_row(&frame) != 0) {
      free(frame.payload);
      return 3;
    }
    if (frame.opcode == 0x1 || frame.opcode == 0x2) {
      if (send_server_frame(conn, 1, frame.opcode, frame.payload, frame.length) != 0) {
        frame_error("echo write failed");
        free(frame.payload);
        return 3;
      }
    } else if (frame.opcode == 0x9) {
      if (send_server_frame(conn, 1, 0xA, frame.payload, frame.length) != 0) {
        frame_error("pong write failed");
        free(frame.payload);
        return 3;
      }
    } else if (frame.opcode == 0x8) {
      if (close_seen) {
        frame_error("duplicate close frame");
        free(frame.payload);
        return 3;
      }
      close_seen = 1;
      if (send_server_frame(conn, 1, 0x8, frame.payload, frame.length) != 0) {
        frame_error("close echo write failed");
        free(frame.payload);
        return 3;
      }
    }
    free(frame.payload);
  }
}

#define COALESCED_FRAME_COUNT 48

static int serve_coalesced(Conn *conn, const char *accept) {
  unsigned char combined[4096];
  char head[512];
  int head_length = switching_head(accept, head, sizeof(head));
  if (head_length < 0)
    return 1;
  memcpy(combined, head, (size_t)head_length);
  size_t used = (size_t)head_length;
  for (int i = 0; i < COALESCED_FRAME_COUNT; i++) {
    if (i == COALESCED_FRAME_COUNT - 2) {
      const unsigned char ping_payload[] = "probe-ka";
      used = append_small_frame(combined, used, sizeof(combined), 1, 0x9,
                                ping_payload, sizeof(ping_payload) - 1);
      if (used == 0)
        return 1;
    }
    if (i % 2 == 0) {
      char text[32];
      int text_length = snprintf(text, sizeof(text), "text-%d", i);
      if (text_length <= 0 || (size_t)text_length >= sizeof(text))
        return 1;
      used = append_small_frame(combined, used, sizeof(combined), 1, 0x1,
                                (const unsigned char *)text, (size_t)text_length);
    } else {
      unsigned char payload[3] = {
        (unsigned char)(i % 256), (unsigned char)((i + 1) % 256), 0x5A};
      used = append_small_frame(combined, used, sizeof(combined), 1, 0x2,
                                payload, sizeof(payload));
    }
    if (used == 0)
      return 1;
  }
  if (send_all(conn, combined, used) != 0)
    return 1;
  int close_seen = 0;
  for (;;) {
    ClientFrame frame;
    int status = read_client_frame(conn, &frame);
    if (status == 0) {
      printf("%s\n", close_seen ? "CLOSED" : "EOF-NO-CLOSE");
      fflush(stdout);
      return close_seen ? 0 : 2;
    }
    if (status < 0)
      return 3;
    if (emit_frame_row(&frame) != 0) {
      free(frame.payload);
      return 3;
    }
    if (frame.opcode == 0x1 || frame.opcode == 0x2) {
      if (send_server_frame(conn, 1, frame.opcode, frame.payload, frame.length) != 0) {
        frame_error("echo write failed");
        free(frame.payload);
        return 3;
      }
    } else if (frame.opcode == 0x9) {
      if (send_server_frame(conn, 1, 0xA, frame.payload, frame.length) != 0) {
        frame_error("pong write failed");
        free(frame.payload);
        return 3;
      }
    } else if (frame.opcode == 0x8) {
      close_seen = 1;
      if (send_server_frame(conn, 1, 0x8, frame.payload, frame.length) != 0) {
        frame_error("close echo write failed");
        free(frame.payload);
        return 3;
      }
    }
    free(frame.payload);
  }
}

static int serve_keepalive(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int close_seen = 0;
  for (;;) {
    ClientFrame frame;
    int status = read_client_frame(conn, &frame);
    if (status == 0) {
      printf("%s\n", close_seen ? "CLOSED" : "EOF-NO-CLOSE");
      fflush(stdout);
      return close_seen ? 0 : 2;
    }
    if (status < 0)
      return 3;
    if (frame.opcode == 0x9) {
      printf("KEEPALIVE-PING ");
      print_hex(frame.payload ? frame.payload : (const unsigned char *)"", frame.length);
      printf("\n");
      fflush(stdout);
      if (send_server_frame(conn, 1, 0xA, frame.payload, frame.length) != 0) {
        frame_error("pong write failed");
        free(frame.payload);
        return 3;
      }
      const unsigned char ack[] = "keepalive-ack";
      if (send_server_frame(conn, 1, 0x1, ack, sizeof(ack) - 1) != 0) {
        frame_error("keepalive ack write failed");
        free(frame.payload);
        return 3;
      }
    } else {
      if (emit_frame_row(&frame) != 0) {
        free(frame.payload);
        return 3;
      }
      if (frame.opcode == 0x1 || frame.opcode == 0x2) {
        if (send_server_frame(conn, 1, frame.opcode, frame.payload, frame.length) != 0) {
          frame_error("echo write failed");
          free(frame.payload);
          return 3;
        }
      } else if (frame.opcode == 0x8) {
        close_seen = 1;
        if (send_server_frame(conn, 1, 0x8, frame.payload, frame.length) != 0) {
          frame_error("close echo write failed");
          free(frame.payload);
          return 3;
        }
      }
    }
    free(frame.payload);
  }
}

static int serve_peer_close_full(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  unsigned char combined[256];
  size_t used = 0;
  const unsigned char data[] = "buffered-one";
  used = append_small_frame(combined, used, sizeof(combined), 1, 0x1,
                            data, sizeof(data) - 1);
  unsigned char close_payload[64];
  const char reason[] = "policy-full";
  size_t reason_length = sizeof(reason) - 1;
  close_payload[0] = (unsigned char)(1008 >> 8);
  close_payload[1] = (unsigned char)(1008 & 0xFF);
  memcpy(close_payload + 2, reason, reason_length);
  used = append_small_frame(combined, used, sizeof(combined), 1, 0x8,
                            close_payload, reason_length + 2);
  if (used == 0 || send_all(conn, combined, used) != 0)
    return 1;
  int close_seen = 0;
  for (;;) {
    ClientFrame frame;
    int status = read_client_frame(conn, &frame);
    if (status == 0) {
      printf("%s\n", close_seen ? "CLOSED" : "EOF-NO-CLOSE");
      fflush(stdout);
      return close_seen ? 0 : 2;
    }
    if (status < 0)
      return 3;
    if (emit_frame_row(&frame) != 0) {
      free(frame.payload);
      return 3;
    }
    if (frame.opcode == 0x8) {
      close_seen = 1;
    } else if (frame.opcode == 0x9) {
      if (send_server_frame(conn, 1, 0xA, frame.payload, frame.length) != 0) {
        frame_error("pong write failed");
        free(frame.payload);
        return 3;
      }
    }
    free(frame.payload);
  }
}

static int serve_stop_before_close(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int before_close = 0;
  for (;;) {
    ClientFrame frame;
    int status = read_client_frame(conn, &frame);
    if (status == 0) {
      printf("EOF-NO-CLOSE\n");
      fflush(stdout);
      return 2;
    }
    if (status < 0)
      return 3;
    if (frame.opcode == 0x8) {
      printf("CLOSE-ONLY %d\n", before_close);
      printf("CLOSE ");
      print_hex(frame.payload ? frame.payload : (const unsigned char *)"", frame.length);
      printf("\n");
      fflush(stdout);
      if (send_server_frame(conn, 1, 0x8, frame.payload, frame.length) != 0) {
        frame_error("close echo write failed");
        free(frame.payload);
        return 3;
      }
      free(frame.payload);
      drain_to_eof(conn);
      printf("CLOSED\n");
      fflush(stdout);
      return 0;
    }
    if (frame.opcode == 0x1 || frame.opcode == 0x2 || frame.opcode == 0x9 ||
        frame.opcode == 0xA) {
      before_close++;
      if (frame.opcode == 0x9) {
        if (send_server_frame(conn, 1, 0xA, frame.payload, frame.length) != 0) {
          frame_error("pong write failed");
          free(frame.payload);
          return 3;
        }
      }
      free(frame.payload);
      continue;
    }
    frame_error("unexpected frame before close");
    free(frame.payload);
    return 3;
  }
}

static int serve_withhold_close(Conn *conn, const char *accept) {
  if (send_upgrade(conn, accept) != 0)
    return 1;
  int close_seen = 0;
  for (;;) {
    ClientFrame frame;
    int status = read_client_frame(conn, &frame);
    if (status == 0) {
      printf("%s\n", close_seen ? "CLOSED" : "EOF-NO-CLOSE");
      fflush(stdout);
      return close_seen ? 0 : 2;
    }
    if (status < 0)
      return 3;
    if (frame.opcode == 0x8) {
      printf("CLIENT-CLOSE ");
      print_hex(frame.payload ? frame.payload : (const unsigned char *)"", frame.length);
      printf("\n");
      fflush(stdout);
      close_seen = 1;
    } else if (frame.opcode == 0x9) {
      if (send_server_frame(conn, 1, 0xA, frame.payload, frame.length) != 0) {
        frame_error("pong write failed");
        free(frame.payload);
        return 3;
      }
    } else if (frame.opcode == 0x1 || frame.opcode == 0x2 || frame.opcode == 0xA) {
      if (emit_frame_row(&frame) != 0) {
        free(frame.payload);
        return 3;
      }
    } else {
      frame_error("unexpected frame");
      free(frame.payload);
      return 3;
    }
    free(frame.payload);
  }
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);
  if (argc != 2) {
    fprintf(stderr, "usage: nats-shape-peer <echo|coalesced|keepalive|peer-close-full|withhold-close|stop-before-close>\n");
    return 2;
  }
  const char *mode = argv[1];
  if (strcmp(mode, "echo") != 0 && strcmp(mode, "coalesced") != 0 &&
      strcmp(mode, "keepalive") != 0 && strcmp(mode, "peer-close-full") != 0 &&
      strcmp(mode, "withhold-close") != 0 && strcmp(mode, "stop-before-close") != 0) {
    fprintf(stderr, "nats-shape-peer: unknown mode %s\n", mode);
    return 2;
  }
  int port = 0;
  int listener = make_listener(&port);
  if (listener < 0) {
    printf("HEAD-ERROR listener setup failed\n");
    fflush(stdout);
    return 1;
  }
  printf("PORT %d\n", port);
  fflush(stdout);
  int client = accept(listener, NULL, NULL);
  close(listener);
  if (client < 0) {
    printf("HEAD-ERROR accept failed\n");
    fflush(stdout);
    return 1;
  }
  Conn conn = {.fd = client};
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  if (read_head(&conn, head, sizeof(head), &head_length) != 0) {
    printf("HEAD-ERROR request head did not arrive\n");
    fflush(stdout);
    close(client);
    return 1;
  }
  char accept_value[64];
  if (validate_head(head, head_length, accept_value, sizeof(accept_value)) != 0) {
    close(client);
    return 1;
  }
  int result = 1;
  if (strcmp(mode, "echo") == 0)
    result = serve_echo(&conn, accept_value);
  else if (strcmp(mode, "coalesced") == 0)
    result = serve_coalesced(&conn, accept_value);
  else if (strcmp(mode, "keepalive") == 0)
    result = serve_keepalive(&conn, accept_value);
  else if (strcmp(mode, "peer-close-full") == 0)
    result = serve_peer_close_full(&conn, accept_value);
  else if (strcmp(mode, "withhold-close") == 0)
    result = serve_withhold_close(&conn, accept_value);
  else
    result = serve_stop_before_close(&conn, accept_value);
  close(client);
  return result;
}
