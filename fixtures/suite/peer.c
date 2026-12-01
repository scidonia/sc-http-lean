/*
 * The tracked loopback fixture peer for the repository conformance suite.
 *
 * Usage: peer <fixtures-directory>
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, then accepts connections until it
 * is killed. Every accepted connection is served on a detached thread, so the `/stall` target
 * can block without preventing later cases from connecting. Every response is read from a file
 * under <fixtures-directory>/responses/; nothing is generated, and no public network is used.
 *
 * Request targets:
 *   /fixed      responses/fixed.http
 *   /chunked    responses/chunked.http
 *   /close      responses/close.http
 *   /nobody204  responses/nobody204.http
 *   /nobody304  responses/nobody304.http
 *   /head       responses/head.http
 *   /malformed  responses/malformed.http
 *   /redirect   responses/redirect.http
 *   /stall      read the request head, then read until the client closes and send nothing
 *
 * An unknown target gets an empty 404 response. The peer is a test fixture: it is always stopped
 * by the suite, which reaps the process and removes the temporary binary directory.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define HEAD_CAP 65536u
#define FILE_CAP (1024u * 1024u)

struct connection {
  int fd;
  const char *fixtures_dir;
};

static int send_all(int fd, const void *data, size_t length) {
  const unsigned char *bytes = (const unsigned char *)data;
  while (length > 0) {
    ssize_t sent = send(fd, bytes, length, MSG_NOSIGNAL);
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

/* Read until the request head's terminating CRLFCRLF. The buffer is NUL-terminated so the
 * request line can be parsed as a string. */
static int read_head(int fd, unsigned char *buffer, size_t capacity, size_t *used_out) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, capacity - used, 0);
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        if (used >= capacity)
          return -1;
        buffer[used] = '\0';
        *used_out = used;
        return 0;
      }
    }
  }
  return -1;
}

static const char *fixture_name(const char *target) {
  if (strcmp(target, "/fixed") == 0)
    return "fixed.http";
  if (strcmp(target, "/chunked") == 0)
    return "chunked.http";
  if (strcmp(target, "/close") == 0)
    return "close.http";
  if (strcmp(target, "/nobody204") == 0)
    return "nobody204.http";
  if (strcmp(target, "/nobody304") == 0)
    return "nobody304.http";
  if (strcmp(target, "/head") == 0)
    return "head.http";
  if (strcmp(target, "/malformed") == 0)
    return "malformed.http";
  if (strcmp(target, "/redirect") == 0)
    return "redirect.http";
  return NULL;
}

static int send_fixture(int fd, const char *fixtures_dir, const char *name) {
  char path[4096];
  int length = snprintf(path, sizeof path, "%s/responses/%s", fixtures_dir, name);
  if (length < 0 || (size_t)length >= sizeof path)
    return -1;
  FILE *file = fopen(path, "rb");
  if (file == NULL) {
    fprintf(stderr, "peer: cannot open fixture %s: %s\n", path, strerror(errno));
    return -1;
  }
  if (fseek(file, 0, SEEK_END) != 0) {
    fclose(file);
    return -1;
  }
  long size = ftell(file);
  if (size < 0 || (unsigned long)size > FILE_CAP) {
    fclose(file);
    fprintf(stderr, "peer: fixture %s is not a readable small file\n", path);
    return -1;
  }
  rewind(file);
  unsigned char *bytes = malloc((size_t)size == 0 ? 1 : (size_t)size);
  if (bytes == NULL) {
    fclose(file);
    return -1;
  }
  size_t got = fread(bytes, 1, (size_t)size, file);
  fclose(file);
  if (got != (size_t)size) {
    free(bytes);
    return -1;
  }
  int failed = send_all(fd, bytes, got);
  free(bytes);
  return failed;
}

static int serve_connection(int fd, const char *fixtures_dir) {
  unsigned char head[HEAD_CAP];
  size_t used = 0;
  if (read_head(fd, head, sizeof head, &used) != 0) {
    fprintf(stderr, "peer: the request head did not arrive\n");
    return -1;
  }
  char method[16];
  char target[2048];
  if (sscanf((const char *)head, "%15s %2047s", method, target) != 2) {
    fprintf(stderr, "peer: the request line did not parse\n");
    return -1;
  }
  (void)method;
  if (strcmp(target, "/stall") == 0) {
    unsigned char sink[4096];
    while (recv(fd, sink, sizeof sink, 0) > 0) {
    }
    return 0;
  }
  const char *name = fixture_name(target);
  if (name == NULL) {
    static const char notFound[] =
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    return send_all(fd, notFound, sizeof notFound - 1);
  }
  return send_fixture(fd, fixtures_dir, name);
}

static void *serve_thread(void *argument) {
  struct connection *connection = argument;
  (void)serve_connection(connection->fd, connection->fixtures_dir);
  close(connection->fd);
  free(connection);
  return NULL;
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <fixtures-directory>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("peer: socket");
    return 1;
  }
  int reuse = 1;
  (void)setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);

  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 16) != 0) {
    perror("peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("peer: getsockname");
    close(listener);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  for (;;) {
    int client = accept(listener, NULL, NULL);
    if (client < 0) {
      if (errno == EINTR)
        continue;
      perror("peer: accept");
      break;
    }
    struct connection *connection = malloc(sizeof *connection);
    if (connection == NULL) {
      close(client);
      continue;
    }
    connection->fd = client;
    connection->fixtures_dir = argv[1];
    pthread_t thread;
    if (pthread_create(&thread, NULL, serve_thread, connection) != 0) {
      close(client);
      free(connection);
      continue;
    }
    pthread_detach(thread);
  }
  close(listener);
  return 0;
}
