/*
 * Loopback TLS peer for the HTTPS/TLS client H2-vs-H1 benchmark.
 *
 * Usage: tls-client-peer <h2|http1> --cert <path> --key <path>
 *
 * Binds 127.0.0.1 on an ephemeral port and prints `PORT <n>` then `LISTENING` on stdout.
 * In `h2` mode it selects ALPN `h2`, sends server SETTINGS, reads the client connection
 * preface and HTTP/2 frames, and answers every HEADERS frame on its stream with a bodyless
 * 200 response (HEADERS `:status 200`, END_HEADERS|END_STREAM). In `http1` mode it selects
 * ALPN `http/1.1` and answers each request head with `HTTP/1.1 200 OK` with
 * `content-length: 0` and keep-alive. Each accepted connection is served on a detached
 * thread and accepts are logged on stderr. No public network is used; the caller supplies
 * the loopback certificate and key generated for the run.
 */
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static volatile sig_atomic_t g_stop = 0;

static void on_signal(int signo) {
  (void)signo;
  g_stop = 1;
}

struct shared {
  SSL_CTX *ctx;
  int mode_h2;
};

struct conn_arg {
  int fd;
  const struct shared *shared;
  unsigned long conn_id;
};

static void log_ssl_error(const char *where) {
  unsigned long err = ERR_get_error();
  if (err != 0) {
    char buf[256];
    ERR_error_string_n(err, buf, sizeof buf);
    fprintf(stderr, "peer %s ssl error: %s\n", where, buf);
  } else {
    fprintf(stderr, "peer %s ssl error\n", where);
  }
}

static int ssl_write_all(SSL *ssl, const void *buf, size_t len) {
  const char *p = (const char *)buf;
  while (len > 0) {
    int chunk = len > 16384 ? 16384 : (int)len;
    int n = SSL_write(ssl, p, chunk);
    if (n <= 0) {
      return -1;
    }
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

/* Reads exactly len bytes. Returns 0 on success, -1 on EOF or error. */
static int ssl_read_exact(SSL *ssl, void *buf, size_t len) {
  char *p = (char *)buf;
  while (len > 0) {
    int n = SSL_read(ssl, p, len > 16384 ? 16384 : (int)len);
    if (n <= 0) {
      return -1;
    }
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  (void)ssl;
  const char *want = (const char *)arg;
  size_t want_len = strlen(want);
  unsigned int i = 0;
  while (i < inlen) {
    unsigned int len = in[i];
    if (i + 1 + len > inlen) {
      break;
    }
    if (len == want_len && memcmp(in + i + 1, want, want_len) == 0) {
      *out = in + i + 1;
      *outlen = (unsigned char)len;
      return SSL_TLSEXT_ERR_OK;
    }
    i += 1 + len;
  }
  return SSL_TLSEXT_ERR_ALERT_FATAL;
}

/* Writes one HTTP/2 frame. */
static int h2_send_frame(SSL *ssl, uint8_t type, uint8_t flags, uint32_t stream_id,
                         const unsigned char *payload, uint32_t len) {
  unsigned char header[9];
  header[0] = (unsigned char)((len >> 16) & 0xff);
  header[1] = (unsigned char)((len >> 8) & 0xff);
  header[2] = (unsigned char)(len & 0xff);
  header[3] = type;
  header[4] = flags;
  header[5] = (unsigned char)((stream_id >> 24) & 0x7f);
  header[6] = (unsigned char)((stream_id >> 16) & 0xff);
  header[7] = (unsigned char)((stream_id >> 8) & 0xff);
  header[8] = (unsigned char)(stream_id & 0xff);
  if (len == 0) {
    return ssl_write_all(ssl, header, sizeof header);
  }
  unsigned char stack_buf[265];
  unsigned char *frame = len <= 256 ? stack_buf : (unsigned char *)malloc(9 + (size_t)len);
  if (frame == NULL) {
    return -1;
  }
  memcpy(frame, header, sizeof header);
  memcpy(frame + sizeof header, payload, len);
  int rc = ssl_write_all(ssl, frame, 9 + (size_t)len);
  if (frame != stack_buf) {
    free(frame);
  }
  return rc;
}

static void serve_h2(SSL *ssl) {
  static const unsigned char preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
  unsigned char got_preface[24];
  if (h2_send_frame(ssl, 0x4, 0, 0, NULL, 0) != 0) {
    return;
  }
  if (ssl_read_exact(ssl, got_preface, sizeof got_preface) != 0) {
    return;
  }
  if (memcmp(got_preface, preface, sizeof got_preface) != 0) {
    fprintf(stderr, "peer h2: bad client preface\n");
    return;
  }
  for (;;) {
    unsigned char header[9];
    if (ssl_read_exact(ssl, header, sizeof header) != 0) {
      return;
    }
    uint32_t len = ((uint32_t)header[0] << 16) | ((uint32_t)header[1] << 8) | header[2];
    uint8_t type = header[3];
    uint8_t flags = header[4];
    uint32_t stream_id = (((uint32_t)header[5] & 0x7f) << 24) |
                         ((uint32_t)header[6] << 16) | ((uint32_t)header[7] << 8) |
                         header[8];
    if (len > (1u << 20)) {
      fprintf(stderr, "peer h2: frame too large\n");
      return;
    }
    unsigned char *payload = NULL;
    if (len > 0) {
      payload = (unsigned char *)malloc(len);
      if (payload == NULL) {
        return;
      }
      if (ssl_read_exact(ssl, payload, len) != 0) {
        free(payload);
        return;
      }
    }
    int rc = 0;
    switch (type) {
      case 0x4: /* SETTINGS */
        if ((flags & 0x1) == 0) {
          rc = h2_send_frame(ssl, 0x4, 0x1, 0, NULL, 0);
        }
        break;
      case 0x6: /* PING */
        if ((flags & 0x1) == 0 && len == 8) {
          rc = h2_send_frame(ssl, 0x6, 0x1, 0, payload, 8);
        }
        break;
      case 0x1: { /* HEADERS */
        static const unsigned char ok_headers[1] = {0x88};
        if (stream_id != 0) {
          rc = h2_send_frame(ssl, 0x1, 0x5, stream_id, ok_headers, 1);
        }
        break;
      }
      default:
        break;
    }
    free(payload);
    if (rc != 0) {
      return;
    }
  }
}

static void serve_h1(SSL *ssl) {
  static const char response[] =
      "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: keep-alive\r\n\r\n";
  char buf[16384];
  size_t used = 0;
  for (;;) {
    char *end = NULL;
    for (size_t i = 0; i + 3 < used; i++) {
      if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' && buf[i + 3] == '\n') {
        end = buf + i + 4;
        break;
      }
    }
    if (end != NULL) {
      size_t head_len = (size_t)(end - buf);
      size_t rest = used - head_len;
      if (rest > 0) {
        memmove(buf, end, rest);
      }
      used = rest;
      if (ssl_write_all(ssl, response, sizeof response - 1) != 0) {
        return;
      }
      continue;
    }
    if (used == sizeof buf) {
      fprintf(stderr, "peer h1: request head too large\n");
      return;
    }
    int n = SSL_read(ssl, buf + used, (int)(sizeof buf - used));
    if (n <= 0) {
      return;
    }
    used += (size_t)n;
  }
}

static void *serve_connection(void *arg) {
  struct conn_arg *ctx = (struct conn_arg *)arg;
  int fd = ctx->fd;
  const struct shared *s = ctx->shared;
  unsigned long conn_id = ctx->conn_id;
  free(ctx);

  SSL *ssl = SSL_new(s->ctx);
  if (ssl == NULL) {
    close(fd);
    return NULL;
  }
  int nodelay = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof nodelay);
  SSL_set_fd(ssl, fd);
  if (SSL_accept(ssl) <= 0) {
    log_ssl_error("accept");
    SSL_free(ssl);
    close(fd);
    return NULL;
  }
  if (s->mode_h2) {
    serve_h2(ssl);
  } else {
    serve_h1(ssl);
  }
  SSL_shutdown(ssl);
  SSL_free(ssl);
  close(fd);
  fprintf(stderr, "peer connection %lu closed\n", conn_id);
  return NULL;
}

int main(int argc, char **argv) {
  if (argc != 6 || strcmp(argv[2], "--cert") != 0 || strcmp(argv[4], "--key") != 0) {
    fprintf(stderr, "usage: tls-client-peer <h2|http1> --cert <path> --key <path>\n");
    return 2;
  }
  int mode_h2;
  if (strcmp(argv[1], "h2") == 0) {
    mode_h2 = 1;
  } else if (strcmp(argv[1], "http1") == 0) {
    mode_h2 = 0;
  } else {
    fprintf(stderr, "tls-client-peer: unknown mode %s\n", argv[1]);
    return 2;
  }
  const char *cert = argv[3];
  const char *key = argv[5];

  signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  memset(&sa, 0, sizeof sa);
  sa.sa_handler = on_signal;
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, NULL);
  sigaction(SIGTERM, &sa, NULL);

  SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
  if (ctx == NULL) {
    log_ssl_error("ctx");
    return 1;
  }
  SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
  if (SSL_CTX_use_certificate_chain_file(ctx, cert) != 1 ||
      SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1) {
    log_ssl_error("certificate");
    SSL_CTX_free(ctx);
    return 1;
  }
  if (SSL_CTX_check_private_key(ctx) != 1) {
    log_ssl_error("private key");
    SSL_CTX_free(ctx);
    return 1;
  }
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select_cb, (void *)(mode_h2 ? "h2" : "http/1.1"));

  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) {
    perror("socket");
    SSL_CTX_free(ctx);
    return 1;
  }
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
    fprintf(stderr, "tls-client-peer: invalid loopback address\n");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) != 0) {
    perror("bind");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  if (listen(lfd, 64) != 0) {
    perror("listen");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  socklen_t len = sizeof addr;
  if (getsockname(lfd, (struct sockaddr *)&addr, &len) != 0) {
    perror("getsockname");
    close(lfd);
    SSL_CTX_free(ctx);
    return 1;
  }
  struct shared shared;
  shared.ctx = ctx;
  shared.mode_h2 = mode_h2;
  printf("PORT %u\n", (unsigned)ntohs(addr.sin_port));
  fflush(stdout);
  printf("LISTENING\n");
  fflush(stdout);

  unsigned long accepts = 0;
  while (!g_stop) {
    fd_set rfds;
    FD_ZERO(&rfds);
    FD_SET(lfd, &rfds);
    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 200000;
    int ready = select(lfd + 1, &rfds, NULL, NULL, &tv);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    if (ready == 0) {
      continue;
    }
    int cfd = accept(lfd, NULL, NULL);
    if (cfd < 0) {
      if (errno == EINTR || errno == ECONNABORTED) {
        continue;
      }
      break;
    }
    accepts++;
    fprintf(stderr, "peer accept %lu\n", accepts);
    struct conn_arg *arg = (struct conn_arg *)malloc(sizeof *arg);
    if (arg == NULL) {
      close(cfd);
      continue;
    }
    arg->fd = cfd;
    arg->shared = &shared;
    arg->conn_id = accepts;
    pthread_t tid;
    if (pthread_create(&tid, NULL, serve_connection, arg) != 0) {
      close(cfd);
      free(arg);
      continue;
    }
    pthread_detach(tid);
  }
  close(lfd);
  fprintf(stderr, "peer accepts %lu\n", accepts);
  SSL_CTX_free(ctx);
  return 0;
}
