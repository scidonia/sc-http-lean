/*
 * Draining TCP peer for the socket-write path micro-driver.
 *
 * Usage: socket-write-peer <ipv4> [port]
 * Binds the given IPv4 address on `port` (0 asks for an ephemeral port), prints
 * `PEER <ipv4> <port>` on stdout, and accepts connections one at a time. For each connection it
 * reads and discards every octet until the peer closes its write side, then sends one completion
 * octet back and closes the connection.
 */
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv) {
  if (argc < 2 || argc > 3) {
    fprintf(stderr, "usage: socket-write-peer <ipv4> [port]\n");
    return 2;
  }
  const char *ip = argv[1];
  unsigned port = argc == 3 ? (unsigned)atoi(argv[2]) : 0;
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
  addr.sin_port = htons((unsigned short)port);
  if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
    fprintf(stderr, "invalid ipv4 address %s\n", ip);
    return 2;
  }
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) != 0) {
    perror("bind");
    return 1;
  }
  if (listen(lfd, 8) != 0) {
    perror("listen");
    return 1;
  }
  socklen_t len = sizeof addr;
  if (getsockname(lfd, (struct sockaddr *)&addr, &len) != 0) {
    perror("getsockname");
    return 1;
  }
  char ipbuf[INET_ADDRSTRLEN];
  if (inet_ntop(AF_INET, &addr.sin_addr, ipbuf, sizeof ipbuf) == NULL) {
    perror("inet_ntop");
    return 1;
  }
  printf("PEER %s %u\n", ipbuf, (unsigned)ntohs(addr.sin_port));
  fflush(stdout);
  for (;;) {
    int cfd = accept(lfd, NULL, NULL);
    if (cfd < 0) {
      break;
    }
    char buf[65536];
    size_t total = 0;
    ssize_t n;
    while ((n = read(cfd, buf, sizeof buf)) > 0) {
      total += (size_t)n;
    }
    char ack = 'A';
    ssize_t written = write(cfd, &ack, 1);
    (void)written;
    close(cfd);
    fprintf(stderr, "peer %s drained %zu octets\n", ip, total);
  }
  close(lfd);
  return 0;
}
