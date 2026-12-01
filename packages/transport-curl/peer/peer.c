/*
 * A small HTTP/1.1 loopback peer for the transport-curl check.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <number>` to standard output, accepts
 * one connection, and serves it:
 *
 *   normal    Read one request head and its Content-Length body. A request with a body is
 *             echoed back (this exercises binary request and response bytes); a request without
 *             one receives a fixed binary payload. The response always carries Content-Length
 *             and `Connection: close`.
 *   deadline  Read the request head, then stall far past the check's configured curl deadline
 *             without writing a response. The check kills the process after curl reports the
 *             deadline.
 *
 * Only loopback is bound, and no external tool is used. Build it with the dev shell's C compiler:
 *
 *   cc -O2 -std=c11 -Wall -Wextra -o peer/transport-curl-peer peer/peer.c
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static const unsigned char FIXED_BODY[] = {0x00, 0x01, 0xFF, 0x6F, 0x6B};

static int write_all(int fd, const void *data, size_t length) {
  const char *cursor = (const char *)data;
  while (length > 0) {
    ssize_t written = send(fd, cursor, length, 0);
    if (written < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (written == 0) {
      return -1;
    }
    cursor += (size_t)written;
    length -= (size_t)written;
  }
  return 0;
}

/* Read until CRLFCRLF. Returns the bytes received (head plus any body prefix), and stores the
 * head length through `head_length`, or -1 when the peer closed or the bound was reached. */
static ssize_t read_head(int fd, char *buffer, size_t capacity, size_t *head_length) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, capacity - used, 0);
    if (received < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (received == 0) {
      return -1;
    }
    used += (size_t)received;
    for (size_t i = 3; i < used; i++) {
      if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' && buffer[i - 1] == '\r' &&
          buffer[i] == '\n') {
        *head_length = i + 1;
        return (ssize_t)used;
      }
    }
  }
  return -1;
}

static size_t find_case_insensitive(const char *haystack, size_t haystack_length,
                                    const char *needle) {
  size_t needle_length = strlen(needle);
  if (needle_length == 0 || haystack_length < needle_length) {
    return (size_t)-1;
  }
  for (size_t i = 0; i + needle_length <= haystack_length; i++) {
    size_t j = 0;
    while (j < needle_length &&
           tolower((unsigned char)haystack[i + j]) ==
               tolower((unsigned char)needle[j])) {
      j++;
    }
    if (j == needle_length) {
      return i;
    }
  }
  return (size_t)-1;
}

static size_t content_length(const char *head, size_t head_length) {
  static const char field[] = "\r\ncontent-length:";
  size_t at = find_case_insensitive(head, head_length, field);
  if (at == (size_t)-1) {
    return 0;
  }
  size_t i = at + strlen(field);
  while (i < head_length && (head[i] == ' ' || head[i] == '\t')) {
    i++;
  }
  size_t value = 0;
  while (i < head_length && head[i] >= '0' && head[i] <= '9') {
    value = value * 10 + (size_t)(head[i] - '0');
    i++;
  }
  return value;
}

static int request_is_post(const char *head, size_t head_length) {
  return head_length >= 5 && memcmp(head, "POST ", 5) == 0;
}

/* Read the request body, using the prefix that arrived with the head. */
static int read_body(int fd, const char *head, size_t head_length, ssize_t received,
                     unsigned char **body_out, size_t *length_out) {
  size_t length = content_length(head, head_length);
  if (length > (size_t)64 * 1024 * 1024) {
    return -1;
  }
  unsigned char *body = malloc(length == 0 ? 1 : length);
  if (body == NULL) {
    return -1;
  }
  size_t have = 0;
  if ((size_t)received > head_length) {
    have = (size_t)received - head_length;
    if (have > length) {
      have = length;
    }
    memcpy(body, head + head_length, have);
  }
  while (have < length) {
    ssize_t got = recv(fd, body + have, length - have, 0);
    if (got < 0) {
      if (errno == EINTR) {
        continue;
      }
      free(body);
      return -1;
    }
    if (got == 0) {
      free(body);
      return -1;
    }
    have += (size_t)got;
  }
  *body_out = body;
  *length_out = length;
  return 0;
}

static void serve(int fd, int deadline_mode) {
  char head[65536];
  size_t head_length = 0;
  ssize_t received = read_head(fd, head, sizeof head, &head_length);
  if (received < 0) {
    return;
  }
  if (deadline_mode) {
    struct timespec pause = {30, 0};
    while (nanosleep(&pause, &pause) != 0 && errno == EINTR) {
    }
    return;
  }
  unsigned char *body = NULL;
  size_t body_length = 0;
  if (read_body(fd, head, head_length, received, &body, &body_length) != 0) {
    return;
  }
  int echo = request_is_post(head, head_length);
  const unsigned char *payload = echo ? body : FIXED_BODY;
  size_t payload_length = echo ? body_length : sizeof FIXED_BODY;
  char header[256];
  int header_length = snprintf(header, sizeof header,
                               "HTTP/1.1 200 OK\r\n"
                               "Content-Type: application/octet-stream\r\n"
                               "Content-Length: %zu\r\n"
                               "Connection: close\r\n"
                               "\r\n",
                               payload_length);
  if (header_length > 0 && (size_t)header_length < sizeof header) {
    if (write_all(fd, header, (size_t)header_length) == 0) {
      write_all(fd, payload, payload_length);
    }
  }
  free(body);
}

int main(int argc, char **argv) {
  int deadline_mode = 0;
  if (argc > 1) {
    if (strcmp(argv[1], "deadline") == 0) {
      deadline_mode = 1;
    } else if (strcmp(argv[1], "normal") != 0) {
      fprintf(stderr, "peer: unknown mode %s\n", argv[1]);
      return 2;
    }
  }
  signal(SIGPIPE, SIG_IGN);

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
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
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
  if (listen(listener, 8) != 0) {
    perror("peer: listen");
    close(listener);
    return 1;
  }

  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int connection = -1;
  while (connection < 0) {
    connection = accept(listener, NULL, NULL);
    if (connection < 0 && errno != EINTR) {
      perror("peer: accept");
      close(listener);
      return 1;
    }
  }
  serve(connection, deadline_mode);
  close(connection);
  close(listener);
  return 0;
}
