/*
 * Loopback HTTP/1.1 large-body peer for the client large-body benchmark.
 *
 * Usage: large-body-peer <body_bytes> <chunk_bytes>
 *
 * Binds 127.0.0.1 on an ephemeral port, prints `PORT <n>` on stdout, and serves every request
 * with a 200 OK chunked response whose body is `body_bytes` octets in `chunk_bytes`-sized
 * chunks. Chunk contents repeat one deterministic pattern per chunk and a chunked trailer block
 * carries the body size, chunk count and additive checksum. Connections are kept alive and
 * served concurrently, one detached thread per accepted connection. Accepts are counted and
 * logged on stderr; stdout carries only the announced port. No public network is used.
 */
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/in.h>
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
  size_t body_bytes;
  size_t chunk_bytes;
  size_t chunks;
  uint64_t checksum;
  unsigned char *chunk_buf;
};

struct conn_arg {
  int fd;
  const struct shared *shared;
  unsigned long conn_id;
};

static int write_all(int fd, const void *buf, size_t len) {
  const char *p = (const char *)buf;
  while (len > 0) {
    ssize_t n = send(fd, p, len, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (n == 0) {
      return -1;
    }
    p += (size_t)n;
    len -= (size_t)n;
  }
  return 0;
}

static int write_str(int fd, const char *s) {
  return write_all(fd, s, strlen(s));
}

/* Reads one request head (through CRLFCRLF) into buf, keeping any pipelined remainder. */
static int read_request(int fd, char *buf, size_t cap, size_t *used) {
  for (;;) {
    for (size_t i = 0; i + 3 < *used; i++) {
      if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' &&
          buf[i + 3] == '\n') {
        size_t head_len = i + 4;
        size_t rest = *used - head_len;
        if (rest > 0) {
          memmove(buf, buf + head_len, rest);
        }
        *used = rest;
        return 0;
      }
    }
    if (*used == cap) {
      /* Request head larger than the buffer: drop what we have and refuse the connection. */
      return -1;
    }
    ssize_t n = recv(fd, buf + *used, cap - *used, 0);
    if (n < 0) {
      if (errno == EINTR) {
        if (g_stop) {
          return -1;
        }
        continue;
      }
      return -1;
    }
    if (n == 0) {
      return -1;
    }
    *used += (size_t)n;
  }
}

static int send_response(int fd, const struct shared *s) {
  char head[512];
  int head_len = snprintf(head, sizeof head,
                          "HTTP/1.1 200 OK\r\n"
                          "content-type: application/octet-stream\r\n"
                          "transfer-encoding: chunked\r\n"
                          "x-body-bytes: %zu\r\n"
                          "x-chunks: %zu\r\n"
                          "connection: keep-alive\r\n"
                          "\r\n",
                          s->body_bytes, s->chunks);
  if (head_len < 0 || (size_t)head_len >= sizeof head) {
    return -1;
  }
  if (write_all(fd, head, (size_t)head_len) != 0) {
    return -1;
  }
  char size_line[64];
  int size_len = snprintf(size_line, sizeof size_line, "%zx\r\n", s->chunk_bytes);
  if (size_len < 0 || (size_t)size_len >= sizeof size_line) {
    return -1;
  }
  for (size_t i = 0; i < s->chunks; i++) {
    if (write_all(fd, size_line, (size_t)size_len) != 0) {
      return -1;
    }
    if (write_all(fd, s->chunk_buf, s->chunk_bytes) != 0) {
      return -1;
    }
    if (write_str(fd, "\r\n") != 0) {
      return -1;
    }
  }
  char term[256];
  int term_len = snprintf(term, sizeof term,
                          "0\r\n"
                          "x-body-bytes: %zu\r\n"
                          "x-chunks: %zu\r\n"
                          "x-checksum: %" PRIu64 "\r\n"
                          "\r\n",
                          s->body_bytes, s->chunks, s->checksum);
  if (term_len < 0 || (size_t)term_len >= sizeof term) {
    return -1;
  }
  if (write_all(fd, term, (size_t)term_len) != 0) {
    return -1;
  }
  return 0;
}

static void *serve_connection(void *arg) {
  struct conn_arg *ctx = (struct conn_arg *)arg;
  int fd = ctx->fd;
  const struct shared *s = ctx->shared;
  unsigned long conn_id = ctx->conn_id;
  free(ctx);

  char buf[16384];
  size_t used = 0;
  while (!g_stop) {
    if (read_request(fd, buf, sizeof buf, &used) != 0) {
      break;
    }
    if (send_response(fd, s) != 0) {
      break;
    }
  }
  close(fd);
  fprintf(stderr, "peer connection %lu closed\n", conn_id);
  return NULL;
}

int main(int argc, char **argv) {
  if (argc != 3) {
    fprintf(stderr, "usage: large-body-peer <body_bytes> <chunk_bytes>\n");
    return 2;
  }
  char *end = NULL;
  errno = 0;
  unsigned long long body_raw = strtoull(argv[1], &end, 10);
  if (errno != 0 || end == argv[1] || *end != '\0' || body_raw == 0) {
    fprintf(stderr, "large-body-peer: invalid body_bytes %s\n", argv[1]);
    return 2;
  }
  errno = 0;
  end = NULL;
  unsigned long long chunk_raw = strtoull(argv[2], &end, 10);
  if (errno != 0 || end == argv[2] || *end != '\0' || chunk_raw == 0) {
    fprintf(stderr, "large-body-peer: invalid chunk_bytes %s\n", argv[2]);
    return 2;
  }
  if (body_raw % chunk_raw != 0) {
    fprintf(stderr, "large-body-peer: body_bytes %llu is not a multiple of chunk_bytes %llu\n",
            body_raw, chunk_raw);
    return 2;
  }
  if (body_raw > (unsigned long long)SIZE_MAX || chunk_raw > (unsigned long long)SIZE_MAX) {
    fprintf(stderr, "large-body-peer: size out of range\n");
    return 2;
  }
  struct shared s;
  s.body_bytes = (size_t)body_raw;
  s.chunk_bytes = (size_t)chunk_raw;
  s.chunks = s.body_bytes / s.chunk_bytes;
  s.chunk_buf = (unsigned char *)malloc(s.chunk_bytes);
  if (s.chunk_buf == NULL) {
    fprintf(stderr, "large-body-peer: out of memory\n");
    return 1;
  }
  uint64_t chunk_sum = 0;
  for (size_t p = 0; p < s.chunk_bytes; p++) {
    unsigned char b = (unsigned char)((p * 7u + 3u) % 251u);
    s.chunk_buf[p] = b;
    chunk_sum += (uint64_t)b;
  }
  s.checksum = chunk_sum * (uint64_t)s.chunks;

  signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  memset(&sa, 0, sizeof sa);
  sa.sa_handler = on_signal;
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, NULL);
  sigaction(SIGTERM, &sa, NULL);

  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) {
    perror("socket");
    free(s.chunk_buf);
    return 1;
  }
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
    fprintf(stderr, "large-body-peer: invalid loopback address\n");
    close(lfd);
    free(s.chunk_buf);
    return 1;
  }
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) != 0) {
    perror("bind");
    close(lfd);
    free(s.chunk_buf);
    return 1;
  }
  if (listen(lfd, 64) != 0) {
    perror("listen");
    close(lfd);
    free(s.chunk_buf);
    return 1;
  }
  socklen_t len = sizeof addr;
  if (getsockname(lfd, (struct sockaddr *)&addr, &len) != 0) {
    perror("getsockname");
    close(lfd);
    free(s.chunk_buf);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(addr.sin_port));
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
    struct conn_arg *ctx = (struct conn_arg *)malloc(sizeof *ctx);
    if (ctx == NULL) {
      close(cfd);
      continue;
    }
    ctx->fd = cfd;
    ctx->shared = &s;
    ctx->conn_id = accepts;
    pthread_t tid;
    if (pthread_create(&tid, NULL, serve_connection, ctx) != 0) {
      close(cfd);
      free(ctx);
      continue;
    }
    pthread_detach(tid);
  }
  close(lfd);
  fprintf(stderr, "peer accepts %lu\n", accepts);
  free(s.chunk_buf);
  return 0;
}
