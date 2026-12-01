/*
 * The loopback HTTP peer for transport-std's runtime checks.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, serves one connection, and exits.
 * No public network and no external tool: one C program over the POSIX socket interface.
 *
 * Modes:
 *   normal           a Content-Length response with the body `hello`, then a clean write shutdown
 *   delayed-partial  the response head, the initial `partial` body at about 1.5 s, then a late
 *                    piece at about 2.75 s, with the connection held open so a deadlined read
 *                    cannot see the rest
 *   hold             no response bytes; the connection is held open so a read can park
 *
 * The held modes end when the client closes its side or at their bounded end (5 s in total from
 * the response head, counting the delayed mode's wait), so a check that abandons the exchange
 * does not leave the peer running indefinitely.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define HEAD_CAP 65536u
#define HOLD_SLICE_MS 100
#define HOLD_SLICES 50
/* The initial body piece lands 1.5 s after the head; the late one at 2.75 s, after the 2000 ms
   absolute deadline a correct exchange races, while a deadline restarted per read would still be
   parked at about 3.5 s and consume it. */
#define INITIAL_MS 1500
#define LATE_MS 1250
#define HELD_SLICES (HOLD_SLICES - (INITIAL_MS + LATE_MS) / HOLD_SLICE_MS)

static const char normal_response[] =
    "HTTP/1.1 200 OK\r\n"
    "Content-Length: 5\r\n"
    "Connection: close\r\n"
    "\r\n"
    "hello";

static const char delayed_head[] =
    "HTTP/1.1 200 OK\r\n"
    "Content-Length: 64\r\n"
    "Connection: close\r\n"
    "\r\n";

static const char delayed_body[] = "partial";
static const char delayed_late[] = "-late";

static int send_all(int fd, const void *data, size_t length) {
  const unsigned char *bytes = (const unsigned char *)data;
  while (length > 0) {
    ssize_t sent = send(fd, bytes, length, 0);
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

/* Keep the connection open without sending a response. Exit on the client's close or at the
   bounded end of the wait, so the peer is never left waiting forever. */
static void hold_open(int fd, int slices) {
  for (int slice = 0; slice < slices; slice++) {
    struct pollfd ready = {.fd = fd, .events = POLLIN, .revents = 0};
    int polled = poll(&ready, 1, HOLD_SLICE_MS);
    if (polled > 0) {
      unsigned char discard[1024];
      ssize_t received = recv(fd, discard, sizeof discard, 0);
      if (received <= 0)
        return;
    }
  }
}

/* A portable millisecond wait that survives a signal interrupting the poll. */
static void wait_ms(long millis) {
  int waited;
  do {
    waited = poll(NULL, 0, (int)millis);
  } while (waited < 0 && errno == EINTR);
}

int main(int argc, char **argv) {
  const char *mode = argc > 1 ? argv[1] : "normal";
  if (strcmp(mode, "normal") != 0 && strcmp(mode, "delayed-partial") != 0 &&
      strcmp(mode, "hold") != 0) {
    fprintf(stderr, "peer: unknown mode %s\n", mode);
    return 2;
  }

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
    close(connection);
    return 1;
  }

  int status = 0;
  if (strcmp(mode, "normal") == 0) {
    if (send_all(connection, normal_response, strlen(normal_response)) != 0)
      status = 1;
    shutdown(connection, SHUT_WR);
  } else if (strcmp(mode, "delayed-partial") == 0) {
    if (send_all(connection, delayed_head, strlen(delayed_head)) != 0)
      status = 1;
    if (status == 0) {
      /* The initial body piece arrives after the head and well before the absolute deadline. */
      wait_ms(INITIAL_MS);
      if (send_all(connection, delayed_body, strlen(delayed_body)) != 0)
        status = 1;
    }
    if (status == 0) {
      /* The late piece is queued after the 2000 ms deadline: a correct exchange has already
         reported the expiry, while a deadline restarted per read is still parked and consumes
         it. */
      wait_ms(LATE_MS);
      if (send_all(connection, delayed_late, strlen(delayed_late)) != 0)
        status = 1;
    }
    if (status == 0)
      hold_open(connection, HELD_SLICES);
  } else {
    hold_open(connection, HOLD_SLICES);
  }
  close(connection);
  return status;
}
