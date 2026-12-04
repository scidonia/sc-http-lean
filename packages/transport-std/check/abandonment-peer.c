/*
 * The loopback abandonment peer for transport-std's runtime checks.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection, consumes the
 * request head, and waits for one explicit `probe` line on standard input. Each probe reports
 * whether the client's connection still has a live read side, using a nonblocking
 * `recv(MSG_PEEK | MSG_DONTWAIT)`: a zero return is `STATE EOF`, `EAGAIN`/`EWOULDBLOCK` is
 * `STATE OPEN`, and unread bytes also leave the side open.
 *
 * A probe that finds the side open peeks again after a short pause, so an explicit close's FIN is
 * not lost to a scheduling race while an abandoned connection still reports `OPEN` once the
 * bounded wait ends. Only loopback is used and no external tool is invoked.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define HEAD_CAP 65536u
#define PROBE_CAP 64u
#define PROBE_SETTLE_MS 5
#define PROBE_SETTLES 200 /* 1 s in total */

/* Consume the request head through its terminating CRLFCRLF. */
static int read_head(int fd) {
  size_t used = 0;
  int matched = 0;
  while (used < HEAD_CAP) {
    unsigned char byte = 0;
    ssize_t received = recv(fd, &byte, 1, 0);
    if (received <= 0)
      return -1;
    used++;
    switch (matched) {
    case 0:
      matched = byte == '\r' ? 1 : 0;
      break;
    case 1:
      matched = byte == '\n' ? 2 : (byte == '\r' ? 1 : 0);
      break;
    case 2:
      matched = byte == '\r' ? 3 : 0;
      break;
    default:
      matched = byte == '\n' ? 4 : 0;
      break;
    }
    if (matched == 4)
      return 0;
  }
  return -1;
}

/* 0 is EOF, 1 is OPEN, and -1 is an unexpected receive error. The peek never blocks; the pause
   between peeks only gives an explicit close's FIN a bounded chance to arrive. */
static int probe_client(int fd) {
  for (int settle = 0; settle < PROBE_SETTLES; settle++) {
    unsigned char peeked = 0;
    ssize_t received = recv(fd, &peeked, 1, MSG_PEEK | MSG_DONTWAIT);
    if (received == 0)
      return 0;
    if (received > 0)
      return 1;
    if (errno == EINTR)
      continue;
    if (errno != EAGAIN && errno != EWOULDBLOCK)
      return -1;
    int waited;
    do {
      waited = poll(NULL, 0, PROBE_SETTLE_MS);
    } while (waited < 0 && errno == EINTR);
  }
  return 1;
}

int main(void) {
  setvbuf(stdout, NULL, _IOLBF, 0);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("peer: socket");
    return 1;
  }
  int reuse = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);

  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_port = htons(0);
  if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1) {
    fprintf(stderr, "peer: could not encode the loopback address\n");
    close(listener);
    return 1;
  }
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("peer: bind");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("peer: getsockname");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("peer: listen");
    close(listener);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int connection = accept(listener, NULL, NULL);
  if (connection < 0) {
    perror("peer: accept");
    close(listener);
    return 1;
  }
  close(listener);

  if (read_head(connection) != 0) {
    fprintf(stderr, "peer: the request head ended before CRLFCRLF\n");
    close(connection);
    return 1;
  }

  char probe[PROBE_CAP];
  if (fgets(probe, sizeof probe, stdin) == NULL) {
    fprintf(stderr, "peer: no probe line arrived\n");
    close(connection);
    return 1;
  }
  if (strncmp(probe, "probe", 5) != 0) {
    fprintf(stderr, "peer: unknown command %s", probe);
    close(connection);
    return 2;
  }

  int state = probe_client(connection);
  if (state == 0)
    printf("STATE EOF\n");
  else if (state == 1)
    printf("STATE OPEN\n");
  else
    printf("STATE ERROR\n");
  fflush(stdout);
  close(connection);
  return state < 0 ? 1 : 0;
}
