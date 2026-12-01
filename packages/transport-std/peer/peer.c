/*
 * The package-local loopback peer for the transport-std checks.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, serves one connection, and exits.
 * No public network, no external tool: one C program with the POSIX socket interface.
 *
 * Modes:
 *   normal   Content-Length response with a fixed binary body
 *   chunked  chunked response with one body chunk and one trailer field
 *   close    close-delimited response (no Content-Length)
 *   echo     Content-Length response whose body is the request body
 *   head     response head for a HEAD request, with no body bytes
 *   reset    read the request, then close with SO_LINGER zero so the client sees a TCP reset
 *            instead of an HTTP response
 *   request  respond with the request head bytes this peer actually received
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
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
#define BODY_CAP (1024u * 1024u)

static const unsigned char fixed_body[] = {0x00, 0x01, 0xFF, 'o', 'k'};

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

/* Read until the request head's terminating CRLFCRLF. */
static int read_head(int fd, unsigned char *buffer, size_t capacity,
                     size_t *head_length, size_t *total) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, capacity - used, 0);
    if (received <= 0)
      return -1;
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
          buffer[i - 1] == '\r' && buffer[i] == '\n') {
        *head_length = i + 1;
        *total = used;
        return 0;
      }
    }
  }
  return -1;
}

/* The decimal Content-Length value in the request head, or 0 when absent. */
static size_t content_length(const unsigned char *head, size_t head_length) {
  const char *p = (const char *)head;
  const char *end = p + head_length;
  while (p < end) {
    const char *line_end = memchr(p, '\n', (size_t)(end - p));
    if (line_end == NULL)
      break;
    if ((size_t)(line_end - p) > 15 &&
        strncasecmp(p, "Content-Length:", 15) == 0) {
      char digits[32];
      size_t count = 0;
      const char *value = p + 15;
      while (value < line_end && (*value == ' ' || *value == '\t'))
        value++;
      while (value < line_end && *value >= '0' && *value <= '9' &&
             count + 1 < sizeof(digits))
        digits[count++] = *value++;
      digits[count] = '\0';
      return (size_t)strtoul(digits, NULL, 10);
    }
    p = line_end + 1;
  }
  return 0;
}

/* Assemble the request body from bytes already read after the head plus further reads. */
static unsigned char *read_body(int fd, const unsigned char *buffer,
                                size_t head_length, size_t total,
                                size_t body_length) {
  unsigned char *body = malloc(body_length == 0 ? 1 : body_length);
  if (body == NULL)
    return NULL;
  size_t present = total - head_length;
  if (present > body_length)
    present = body_length;
  if (present > 0)
    memcpy(body, buffer + head_length, present);
  size_t got = present;
  while (got < body_length) {
    ssize_t received = recv(fd, body + got, body_length - got, 0);
    if (received <= 0) {
      free(body);
      return NULL;
    }
    got += (size_t)received;
  }
  return body;
}

static int serve(int client, const char *mode) {
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  size_t total = 0;
  if (read_head(client, head, sizeof(head), &head_length, &total) != 0) {
    fprintf(stderr, "peer: the request head did not arrive\n");
    return -1;
  }

  if (strcmp(mode, "request") == 0) {
    char reply[256];
    int reply_length = snprintf(
        reply, sizeof(reply),
        "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
        head_length);
    if (reply_length < 0 || (size_t)reply_length >= sizeof(reply))
      return -1;
    if (send_all(client, reply, (size_t)reply_length) != 0)
      return -1;
    return send_all(client, head, head_length);
  }

  if (strcmp(mode, "reset") == 0) {
    struct linger abortive;
    abortive.l_onoff = 1;
    abortive.l_linger = 0;
    if (setsockopt(client, SOL_SOCKET, SO_LINGER, &abortive,
                   sizeof(abortive)) != 0) {
      perror("peer: SO_LINGER");
      return -1;
    }
    return 0;
  }

  if (strcmp(mode, "echo") == 0) {
    size_t body_length = content_length(head, head_length);
    if (body_length > BODY_CAP) {
      fprintf(stderr, "peer: the request body is larger than the peer's bound\n");
      return -1;
    }
    unsigned char *body =
        read_body(client, head, head_length, total, body_length);
    if (body == NULL) {
      fprintf(stderr, "peer: the request body did not arrive\n");
      return -1;
    }
    char reply[256];
    int reply_length = snprintf(
        reply, sizeof(reply),
        "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
        body_length);
    int failed = reply_length < 0 || (size_t)reply_length >= sizeof(reply) ||
                 send_all(client, reply, (size_t)reply_length) != 0 ||
                 send_all(client, body, body_length) != 0;
    free(body);
    return failed ? -1 : 0;
  }

  if (strcmp(mode, "normal") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    if (send_all(client, reply, sizeof(reply) - 1) != 0)
      return -1;
    return send_all(client, fixed_body, sizeof(fixed_body));
  }

  if (strcmp(mode, "chunked") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        "5\r\nhello\r\n"
        "0\r\n"
        "X-Trailer: yes\r\n"
        "\r\n";
    return send_all(client, reply, sizeof(reply) - 1);
  }

  if (strcmp(mode, "close") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"
        "close-delimited";
    return send_all(client, reply, sizeof(reply) - 1);
  }

  if (strcmp(mode, "head") == 0) {
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
    return send_all(client, reply, sizeof(reply) - 1);
  }

  fprintf(stderr, "peer: unknown mode %s\n", mode);
  return -1;
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s normal|chunked|close|echo|head|reset|request\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("peer: socket");
    return 1;
  }
  int reuse = 1;
  (void)setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

  struct sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof(address)) != 0) {
    perror("peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("peer: listen");
    close(listener);
    return 1;
  }

  socklen_t address_length = sizeof(address);
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("peer: getsockname");
    close(listener);
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  if (client < 0) {
    perror("peer: accept");
    close(listener);
    return 1;
  }

  int status = serve(client, argv[1]);
  if (strcmp(argv[1], "reset") == 0) {
    /* serve() armed SO_LINGER zero, so close sends a reset rather than a FIN. */
    close(client);
  } else {
    shutdown(client, SHUT_WR);
    close(client);
  }
  close(listener);
  return status == 0 ? 0 : 1;
}
