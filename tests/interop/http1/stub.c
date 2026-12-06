/*
 * A stalling upstream for the HTTP/1.1 interop suite.
 *
 * The stub binds only 127.0.0.1 on the port named on the command line, prints `PORT <n>` after the
 * bind, and accepts connections. The readiness probe connects and closes without sending bytes, so
 * such a connection is discarded and the accept loop continues. The first connection that carries
 * a request line is recorded to the record path, and that connection is then held open without a
 * response; nginx is the proxy that owns the client exchange, and the suite's deadline is what
 * ends the client's wait. The harness stops the stub with SIGTERM.
 *
 * Usage: stub <record-path> <port>
 *
 * It uses no public network and writes nothing except the record path it is given.
 */
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define REQUEST_BUFFER 4096

/* Append one line to the record file. Returns 0 on success. */
static int record_line(const char *path, const char *line) {
  int fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd < 0) {
    return -1;
  }
  size_t length = strlen(line);
  size_t written = 0;
  while (written < length) {
    ssize_t count = write(fd, line + written, length - written);
    if (count < 0) {
      if (errno == EINTR) {
        continue;
      }
      close(fd);
      return -1;
    }
    written += (size_t)count;
  }
  if (close(fd) != 0) {
    return -1;
  }
  return 0;
}

int main(int argc, char **argv) {
  if (argc != 3) {
    fprintf(stderr, "usage: %s <record-path> <port>\n", argv[0]);
    return 2;
  }
  const char *record = argv[1];
  char *end = NULL;
  long requested = strtol(argv[2], &end, 10);
  if (end == argv[2] || *end != '\0' || requested <= 0 || requested > 65535) {
    fprintf(stderr, "stub: %s is not a port\n", argv[2]);
    return 2;
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("stub: socket");
    return 1;
  }
  int reuse = 1;
  if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
    perror("stub: setsockopt");
    close(listener);
    return 1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_port = htons((unsigned short)requested);
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (bind(listener, (struct sockaddr *)&address, sizeof(address)) != 0) {
    perror("stub: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 8) != 0) {
    perror("stub: listen");
    close(listener);
    return 1;
  }
  printf("PORT %ld\n", requested);
  fflush(stdout);

  for (;;) {
    int connection = accept(listener, NULL, NULL);
    if (connection < 0) {
      if (errno == EINTR) {
        continue;
      }
      perror("stub: accept");
      close(listener);
      return 1;
    }
    struct timeval bound;
    bound.tv_sec = 2;
    bound.tv_usec = 0;
    (void)setsockopt(connection, SOL_SOCKET, SO_RCVTIMEO, &bound, sizeof(bound));

    char buffer[REQUEST_BUFFER];
    size_t used = 0;
    buffer[0] = '\0';
    while (used < sizeof(buffer) - 1) {
      ssize_t count = read(connection, buffer + used, sizeof(buffer) - 1 - used);
      if (count > 0) {
        used += (size_t)count;
        buffer[used] = '\0';
        if (strstr(buffer, "\r\n\r\n") != NULL) {
          break;
        }
        continue;
      }
      if (count == 0) {
        break;
      }
      if (errno == EINTR) {
        continue;
      }
      break;
    }

    if (used == 0) {
      /* The readiness probe connected and closed without a request. */
      close(connection);
      continue;
    }

    buffer[used] = '\0';
    char *lineEnd = strstr(buffer, "\r\n");
    if (lineEnd != NULL) {
      *lineEnd = '\0';
    }
    if (record_line(record, buffer) != 0) {
      perror("stub: record");
      close(connection);
      close(listener);
      return 1;
    }
    /* The upstream request is recorded and this connection is never answered. */
    for (;;) {
      pause();
    }
  }
}
