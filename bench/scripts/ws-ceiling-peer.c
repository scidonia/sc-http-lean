/*
 * Raw TCP octet echo peer for the WebSocket load-generator ceiling arm.
 *
 * Binds 127.0.0.1 on an ephemeral port, prints `PORT <n>` on stdout, and accepts connections
 * one at a time. For each connection it echoes every received octet back in order until the
 * peer closes its write side, then closes the connection and accepts the next one. No HTTP
 * upgrade and no WebSocket framing are processed; the server route is not involved.
 */
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int write_all(int fd, const char *buf, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    ssize_t n = write(fd, buf + sent, len - sent);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (n == 0) {
      return -1;
    }
    sent += (size_t)n;
  }
  return 0;
}

int main(int argc, char **argv) {
  (void)argv;
  if (argc != 1) {
    fprintf(stderr, "usage: ws-ceiling-peer\n");
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);
  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) {
    perror("socket");
    return 1;
  }
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
    fprintf(stderr, "invalid loopback address\n");
    close(lfd);
    return 1;
  }
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) != 0) {
    perror("bind");
    close(lfd);
    return 1;
  }
  if (listen(lfd, 8) != 0) {
    perror("listen");
    close(lfd);
    return 1;
  }
  socklen_t len = sizeof addr;
  if (getsockname(lfd, (struct sockaddr *)&addr, &len) != 0) {
    perror("getsockname");
    close(lfd);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(addr.sin_port));
  fflush(stdout);
  for (;;) {
    int cfd = accept(lfd, NULL, NULL);
    if (cfd < 0) {
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    char buf[65536];
    int failed = 0;
    for (;;) {
      ssize_t n = read(cfd, buf, sizeof buf);
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        failed = 1;
        break;
      }
      if (n == 0) {
        break;
      }
      if (write_all(cfd, buf, (size_t)n) != 0) {
        failed = 1;
        break;
      }
    }
    (void)failed;
    close(cfd);
  }
  close(lfd);
  return 0;
}
