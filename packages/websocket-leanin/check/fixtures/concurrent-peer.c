/*
 * The check-local loopback RFC 6455 peer for the concurrent-writer contract.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection, validates the
 * client's RFC 6455 upgrade head (computing Sec-WebSocket-Accept itself, with no OpenSSL
 * dependency), answers with a 101, reads client frames, and reports every frame it observes on
 * standard output:
 *
 *   FRAME <T|B> <hex payload>   one complete, masked, final data frame, in arrival order
 *   CLOSE <hex payload>         one client close frame
 *   EOF                         the client ended the carrier after its close frame
 *   EOF-NO-CLOSE                the carrier ended before any client close frame
 *   FRAME-ERROR <detail>        a malformed, unmasked, truncated, or unexpected frame
 *   HEAD-ERROR <detail>         the client's upgrade head failed validation
 *
 * A close frame is echoed exactly once, with the same payload, as an unmasked server close frame.
 * The peer never binds a public interface and reaches no external service.
 *
 * Usage: concurrent-peer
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

static int read_exact(Conn *conn, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    ssize_t received = recv(conn->fd, buffer + used, length - used, 0);
    if (received < 0 && errno == EINTR)
      continue;
    if (received <= 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

static int read_head(Conn *conn, unsigned char *buffer, size_t capacity, size_t *used) {
  size_t filled = 0;
  while (filled < capacity) {
    ssize_t received = recv(conn->fd, buffer + filled, capacity - filled, 0);
    if (received < 0 && errno == EINTR)
      continue;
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

static int send_frame(Conn *conn, unsigned char opcode, const unsigned char *payload,
                      size_t length) {
  if (length > 125)
    return -1;
  unsigned char frame[128];
  size_t used = 0;
  frame[used++] = (unsigned char)(0x80 | (opcode & 0x0F));
  frame[used++] = (unsigned char)length;
  if (length > 0)
    memcpy(frame + used, payload, length);
  used += length;
  return send_all(conn, frame, used);
}

/* Report the client's request head validation and compute the accept value. */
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

int main(void) {
  signal(SIGPIPE, SIG_IGN);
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
  char accept[64];
  if (validate_head(head, head_length, accept, sizeof(accept)) != 0) {
    close(client);
    return 1;
  }
  if (send_upgrade(&conn, accept) != 0) {
    printf("HEAD-ERROR upgrade response write failed\n");
    fflush(stdout);
    close(client);
    return 1;
  }

  int close_count = 0;
  for (;;) {
    unsigned char header[2];
    size_t got = 0;
    while (got < 2) {
      ssize_t received = recv(conn.fd, header + got, 2 - got, 0);
      if (received < 0 && errno == EINTR)
        continue;
      if (received <= 0) {
        if (got == 0) {
          if (close_count == 0)
            printf("EOF-NO-CLOSE\n");
          else
            printf("EOF\n");
          fflush(stdout);
          close(client);
          return close_count == 0 ? 2 : 0;
        }
        printf("FRAME-ERROR truncated header\n");
        fflush(stdout);
        close(client);
        return 3;
      }
      got += (size_t)received;
    }
    int fin = (header[0] & 0x80) != 0;
    unsigned char opcode = header[0] & 0x0F;
    int reserved = header[0] & 0x70;
    int masked = (header[1] & 0x80) != 0;
    if (reserved != 0 || !masked) {
      printf("FRAME-ERROR reserved bits set or frame unmasked\n");
      fflush(stdout);
      close(client);
      return 3;
    }
    size_t declared = header[1] & 0x7F;
    if (declared == 126) {
      unsigned char extended[2];
      if (read_exact(&conn, extended, 2) != 0) {
        printf("FRAME-ERROR truncated extended length\n");
        fflush(stdout);
        close(client);
        return 3;
      }
      declared = ((size_t)extended[0] << 8) | extended[1];
    } else if (declared == 127) {
      unsigned char extended[8];
      if (read_exact(&conn, extended, 8) != 0) {
        printf("FRAME-ERROR truncated extended length\n");
        fflush(stdout);
        close(client);
        return 3;
      }
      declared = 0;
      for (int i = 0; i < 8; i++)
        declared = (declared << 8) | extended[i];
    }
    if (declared > FRAME_CAP) {
      printf("FRAME-ERROR declared payload exceeds peer cap\n");
      fflush(stdout);
      close(client);
      return 3;
    }
    if ((opcode & 0x08) != 0 && (!fin || declared > 125)) {
      printf("FRAME-ERROR malformed control frame\n");
      fflush(stdout);
      close(client);
      return 3;
    }
    unsigned char mask[4];
    if (read_exact(&conn, mask, 4) != 0) {
      printf("FRAME-ERROR truncated mask\n");
      fflush(stdout);
      close(client);
      return 3;
    }
    unsigned char *payload = NULL;
    if (declared > 0) {
      payload = malloc(declared);
      if (payload == NULL) {
        printf("FRAME-ERROR allocation failed\n");
        fflush(stdout);
        close(client);
        return 3;
      }
      if (read_exact(&conn, payload, declared) != 0) {
        printf("FRAME-ERROR truncated payload\n");
        fflush(stdout);
        free(payload);
        close(client);
        return 3;
      }
      for (size_t i = 0; i < declared; i++)
        payload[i] ^= mask[i % 4];
    }
    if (opcode == 0x1 || opcode == 0x2) {
      if (!fin) {
        printf("FRAME-ERROR fragmented data frame\n");
        fflush(stdout);
        free(payload);
        close(client);
        return 3;
      }
      if (close_count > 0) {
        printf("FRAME-ERROR data frame after close\n");
        fflush(stdout);
        free(payload);
        close(client);
        return 3;
      }
      printf("FRAME %c ", opcode == 0x1 ? 'T' : 'B');
      print_hex(payload ? payload : (const unsigned char *)"", declared);
      printf("\n");
      fflush(stdout);
    } else if (opcode == 0x8) {
      close_count++;
      printf("CLOSE ");
      print_hex(payload ? payload : (const unsigned char *)"", declared);
      printf("\n");
      fflush(stdout);
      if (close_count == 1) {
        if (send_frame(&conn, 0x8, payload ? payload : (const unsigned char *)"", declared) != 0) {
          printf("FRAME-ERROR close echo write failed\n");
          fflush(stdout);
          free(payload);
          close(client);
          return 3;
        }
      }
    } else if (opcode == 0x9) {
      if (send_frame(&conn, 0xA, payload ? payload : (const unsigned char *)"", declared) != 0) {
        printf("FRAME-ERROR pong write failed\n");
        fflush(stdout);
        free(payload);
        close(client);
        return 3;
      }
    } else if (opcode == 0xA) {
      /* Unexpected but harmless pong from a client; ignore it. */
    } else {
      printf("FRAME-ERROR unexpected opcode %u\n", (unsigned)opcode);
      fflush(stdout);
      free(payload);
      close(client);
      return 3;
    }
    free(payload);
  }
}
