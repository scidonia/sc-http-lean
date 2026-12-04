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
 *   close-before-release
 *            read and report the request, then close with SO_LINGER zero so the client sees a TCP
 *            reset, and only after that close print `RESET` and `DONE`. The marker is written
 *            after the close, so a check can observe that the reset was sent before the client
 *            releases its own carrier
 *   request  respond with the request head bytes this peer actually received
 *
 * The reusable-connection modes report structured rows on stdout, one `ACCEPT <id>` per accepted
 * carrier, one `REQUEST <accept> <ordinal> <bytes> <hex head>` per complete request head, and one
 * `BYTES <accept> <count>` with every byte read from that carrier, so the check binds each actual
 * head to the carrier it arrived on and can prove the carrier's total received bytes:
 *   keepalive   accept one carrier, read two sequential bodyless requests, answer each with a
 *               fixed-length reusable response, and report the carrier's received byte count
 *   closeheader accept two carriers; the first request gets a fixed-length response carrying
 *               `Connection: close`, the second a fixed-length reusable response
 *   closedelim  accept two carriers; the first request gets a close-delimited response with no
 *               Content-Length, Transfer-Encoding or Connection field, the second a fixed-length
 *               reusable response
 *   guard       accept one carrier and drain it to EOF while waiting for the driver's `END` line
 *               on standard input; every byte received is counted, so a partial or complete head
 *               is reported rather than discarded, and `BYTES 1 <count>` and `DONE` are printed
 *               only after both the socket EOF and the settle line have been observed
 *   overlap     accept one carrier, read and report the first request head, print `READY`, and
 *               read nothing from the socket until the driver's `RELEASE` line. The pause keeps a
 *               first request body larger than the loopback buffers outstanding at the client.
 *               After the release the peer reads that body, answers it with the fixed reusable
 *               response, and drains the carrier to EOF counting every byte, so a competing
 *               request's bytes appear in `BYTES 1 <count>` rather than being discarded.
 *   length      accept one carrier, report its request head, answer a request that declares no
 *               body as soon as the head arrives, and for a declared body send the empty response
 *               as soon as the received count reaches that declaration while continuing to drain
 *               and count through EOF; a short body gets no response. The exact received total is
 *               reported and the peer settles without waiting for a driver line. It exists so a
 *               writer that completed its body is not left waiting for a response, a writer that
 *               stopped short is reported as partial, and an overrun still appears after the
 *               response.
 *   close-before-release
 *               accept one carrier, report its request head, close it with SO_LINGER zero so the
 *               client sees a TCP reset, then print `RESET` and `DONE`. The `RESET` row is written
 *               only after the abortive close, so a check that reads it knows the peer already
 *               reset the carrier before the client's release runs.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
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

/* Read the request head one byte at a time, so no body or chunk byte is consumed before the
 * stream mode parses the framing. */
static int read_head_exact(int fd, unsigned char *buffer, size_t capacity,
                           size_t *head_length) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, 1, 0);
    if (received <= 0)
      return -1;
    used += 1;
    if (used >= 4 && buffer[used - 4] == '\r' && buffer[used - 3] == '\n' &&
        buffer[used - 2] == '\r' && buffer[used - 1] == '\n') {
      *head_length = used;
      return 0;
    }
  }
  return -1;
}

/* Whether the request head carries the named field, compared without case. */
static int header_present(const unsigned char *head, size_t head_length, const char *name) {
  size_t name_length = strlen(name);
  const char *p = (const char *)head;
  const char *end = p + head_length;
  while (p < end) {
    const char *line_end = memchr(p, '\n', (size_t)(end - p));
    if (line_end == NULL)
      break;
    if ((size_t)(line_end - p) > name_length &&
        strncasecmp(p, name, name_length) == 0)
      return 1;
    p = line_end + 1;
  }
  return 0;
}

/* Read one CRLF-terminated line, one byte at a time, so a chunk's payload stays unread. */
static int read_crlf_line(int fd, unsigned char *line, size_t capacity, size_t *length) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, line + used, 1, 0);
    if (received <= 0)
      return -1;
    used += 1;
    if (line[used - 1] == '\n') {
      *length = used;
      return 0;
    }
  }
  return -1;
}

/* The chunk-size line's hexadecimal count, or -1 when the line carries no digits. */
static int parse_chunk_size(const unsigned char *line, size_t length, size_t *size) {
  size_t value = 0;
  int digits = 0;
  for (size_t i = 0; i < length; i++) {
    unsigned char c = line[i];
    unsigned int digit;
    if (c >= '0' && c <= '9')
      digit = (unsigned int)(c - '0');
    else if (c >= 'a' && c <= 'f')
      digit = (unsigned int)(c - 'a') + 10;
    else if (c >= 'A' && c <= 'F')
      digit = (unsigned int)(c - 'A') + 10;
    else
      break;
    value = value * 16 + digit;
    digits++;
  }
  if (digits == 0)
    return -1;
  *size = value;
  return 0;
}

/* Read exactly count bytes, or fail. */
static int read_exact(int fd, unsigned char *buffer, size_t count) {
  size_t got = 0;
  while (got < count) {
    ssize_t received = recv(fd, buffer + got, count - got, 0);
    if (received <= 0)
      return -1;
    got += (size_t)received;
  }
  return 0;
}

/* Consume every nonempty request chunk and report its payload. A request that carries no
 * `Transfer-Encoding` and no body is reported as zero chunks and answered immediately, so a
 * source the sender ignored cannot leave the peer waiting for framing that will not arrive. */
static int read_chunked_request(int fd, int accept_id) {
  unsigned char line[256];
  int ordinal = 0;
  for (;;) {
    size_t line_length = 0;
    if (read_crlf_line(fd, line, sizeof(line), &line_length) != 0) {
      fprintf(stderr, "peer: a chunk size line did not arrive\n");
      return -1;
    }
    size_t chunk_size = 0;
    if (parse_chunk_size(line, line_length, &chunk_size) != 0) {
      fprintf(stderr, "peer: a chunk size line did not carry a count\n");
      return -1;
    }
    if (chunk_size == 0) {
      /* Consume the trailer section, ending at the blank line. */
      for (;;) {
        size_t trailer_length = 0;
        if (read_crlf_line(fd, line, sizeof(line), &trailer_length) != 0) {
          fprintf(stderr, "peer: the chunked trailer section did not arrive\n");
          return -1;
        }
        if (trailer_length == 2 && line[0] == '\r' && line[1] == '\n')
          break;
      }
      return 0;
    }
    if (chunk_size > BODY_CAP) {
      fprintf(stderr, "peer: a request chunk is larger than the peer's bound\n");
      return -1;
    }
    unsigned char *payload = malloc(chunk_size);
    if (payload == NULL)
      return -1;
    unsigned char terminator[2];
    if (read_exact(fd, payload, chunk_size) != 0 ||
        read_exact(fd, terminator, sizeof(terminator)) != 0 ||
        terminator[0] != '\r' || terminator[1] != '\n') {
      free(payload);
      fprintf(stderr, "peer: a request chunk ended without its CRLF\n");
      return -1;
    }
    ordinal += 1;
    printf("CHUNK %d %d %zu ", accept_id, ordinal, chunk_size);
    for (size_t i = 0; i < chunk_size; i++)
      printf("%02x", payload[i]);
    printf("\n");
    fflush(stdout);
    free(payload);
  }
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

/* Report one accepted carrier. Flushed per row so a driver that reaps the peer still reads a
 * settled report. */
static void report_accept(int accept_id) {
  printf("ACCEPT %d\n", accept_id);
  fflush(stdout);
}

/* Report one complete request head, hex-encoded so the check parses the actual bytes the peer
 * received rather than a rendering of them. */
static void report_request(int accept_id, int ordinal,
                           const unsigned char *head, size_t head_length) {
  printf("REQUEST %d %d %zu ", accept_id, ordinal, head_length);
  for (size_t i = 0; i < head_length; i++)
    printf("%02x", head[i]);
  printf("\n");
  fflush(stdout);
}

/* Report every byte read from one accepted carrier, counting partial and complete request bytes
 * alike. */
static void report_bytes(int accept_id, size_t count) {
  printf("BYTES %d %zu\n", accept_id, count);
  fflush(stdout);
}

/* Report that the peer completed its script, so a report that ends without this row was killed
 * rather than finished. */
static void report_settled(void) {
  printf("DONE\n");
  fflush(stdout);
}

static int accept_client(int listener) {
  int client = accept(listener, NULL, NULL);
  if (client < 0)
    perror("peer: accept");
  return client;
}

/* A fixed-length 200 response with the peer's binary body, reusable unless `close_field` asks the
 * client to end the carrier. */
static int send_fixed(int client, int close_field) {
  static const char reusable[] = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
  static const char closing[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
  const char *reply = close_field ? closing : reusable;
  if (send_all(client, reply, strlen(reply)) != 0)
    return -1;
  return send_all(client, fixed_body, sizeof(fixed_body));
}

/* Read exactly one complete bodyless request head and report it against its carrier. */
static int read_and_report(int client, int accept_id, int ordinal) {
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  size_t total = 0;
  if (read_head(client, head, sizeof(head), &head_length, &total) != 0) {
    fprintf(stderr, "peer: accept %d request %d did not arrive\n", accept_id,
            ordinal);
    return -1;
  }
  if (total != head_length) {
    fprintf(stderr, "peer: accept %d request %d carried bytes after its head\n",
            accept_id, ordinal);
    return -1;
  }
  report_request(accept_id, ordinal, head, head_length);
  return 0;
}

/* One carrier's receive state while reading complete request heads: bytes that follow a head
 * stay buffered for the next read, so a receive that returns part of the next request is not
 * discarded. `total` counts every byte read from the socket. */
struct head_reader {
  unsigned char buffer[HEAD_CAP];
  size_t begin;
  size_t end;
  size_t total;
};

/* Read one complete request head from `reader`, preserving any bytes that follow it. */
static int read_head_buffered(int fd, struct head_reader *reader,
                              unsigned char *head, size_t *head_length) {
  for (;;) {
    for (size_t i = reader->begin + 3; i < reader->end; i++) {
      if (reader->buffer[i - 3] == '\r' && reader->buffer[i - 2] == '\n' &&
          reader->buffer[i - 1] == '\r' && reader->buffer[i] == '\n') {
        size_t length = i + 1 - reader->begin;
        memcpy(head, reader->buffer + reader->begin, length);
        *head_length = length;
        reader->begin = i + 1;
        return 0;
      }
    }
    if (reader->end == sizeof(reader->buffer)) {
      if (reader->begin == 0)
        return -1;
      memmove(reader->buffer, reader->buffer + reader->begin,
              reader->end - reader->begin);
      reader->end -= reader->begin;
      reader->begin = 0;
    }
    ssize_t received = recv(fd, reader->buffer + reader->end,
                            sizeof(reader->buffer) - reader->end, 0);
    if (received <= 0)
      return -1;
    reader->end += (size_t)received;
    reader->total += (size_t)received;
  }
}

/* Serve the carrier the overlapping-start and start-vs-close cases drive. The first request's
 * head is reported and `READY` announced while the socket is left unread: a first body larger than
 * the loopback buffers keeps its write outstanding at the client, so the driver can call the
 * competing public entry point while that write is still in progress. Only the driver's release
 * line resumes reading. The body is consumed, answered with the fixed reusable response so the
 * winning exchange can complete, and everything after it is drained and counted to EOF, so a
 * competing request's bytes appear in the report instead of being discarded. */
static int serve_overlap(int listener) {
  int client = accept_client(listener);
  if (client < 0)
    return -1;
  report_accept(1);
  struct head_reader reader;
  memset(&reader, 0, sizeof(reader));
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  if (read_head_buffered(client, &reader, head, &head_length) != 0) {
    fprintf(stderr, "peer: overlap: the first request head did not arrive\n");
    close(client);
    return -1;
  }
  report_request(1, 1, head, head_length);
  size_t body_length = content_length(head, head_length);
  printf("READY\n");
  fflush(stdout);

  /* The pause: nothing is read from the socket until the driver releases the peer. */
  int released = 0;
  while (!released) {
    char chunk[32];
    ssize_t read_bytes = read(STDIN_FILENO, chunk, sizeof(chunk));
    if (read_bytes < 0) {
      if (errno == EINTR)
        continue;
      perror("peer: overlap: read");
      return -1;
    }
    if (read_bytes == 0) {
      fprintf(stderr, "peer: overlap: the driver ended before releasing\n");
      close(client);
      return -1;
    }
    if (memchr(chunk, '\n', (size_t)read_bytes) != NULL)
      released = 1;
  }

  /* Bytes read while scanning for the head's terminator are already body content and count
   * toward both the body and the carrier's total. */
  size_t present = reader.total - head_length;
  size_t body_got = present < body_length ? present : body_length;
  while (body_got < body_length) {
    unsigned char chunk[16384];
    size_t want = body_length - body_got;
    if (want > sizeof(chunk))
      want = sizeof(chunk);
    ssize_t received = recv(client, chunk, want, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      perror("peer: overlap: recv");
      return -1;
    }
    if (received == 0)
      break;
    body_got += (size_t)received;
    reader.total += (size_t)received;
  }
  /* The winning request is answered only once its complete body arrived, so a truncated first
   * write is observable at the client as an ended carrier rather than a stray response. */
  if (body_got == body_length && send_fixed(client, 0) != 0) {
    close(client);
    return -1;
  }

  /* Everything after the first request is a competing request's bytes (or nothing); count them so
   * the driver's exact-byte assertion can see them. */
  unsigned char scratch[16384];
  for (;;) {
    ssize_t received = recv(client, scratch, sizeof(scratch), 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      perror("peer: overlap: drain");
      return -1;
    }
    if (received == 0)
      break;
    reader.total += (size_t)received;
  }
  report_bytes(1, reader.total);
  close(client);
  report_settled();
  return 0;
}

/* Serve the declared-length cases. A request that declares no body is answered as soon as its
 * complete head arrives, because an adapter that writes an empty-bodied request and then waits for
 * a response never produces the EOF such a peer would otherwise wait for. A request that declares
 * body bytes is answered the moment the received count reaches that declaration, so a writer that
 * completed its body and waits for the response is not left waiting; the peer then keeps draining
 * and counting through EOF, so bytes beyond the declaration still appear in its report. A short
 * body that ends before the declaration gets no response at all and is reported as the partial
 * count it was. Either way the peer reports its received total and settles without needing a
 * driver line. */
static int serve_length(int listener) {
  int client = accept_client(listener);
  if (client < 0)
    return -1;
  report_accept(1);
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  if (read_head_exact(client, head, sizeof(head), &head_length) != 0) {
    fprintf(stderr, "peer: length: the request head did not arrive\n");
    close(client);
    return -1;
  }
  report_request(1, 1, head, head_length);
  size_t declared = content_length(head, head_length);
  size_t body = 0;
  int responded = 0;
  static const char reply[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
  if (declared == 0) {
    report_bytes(1, head_length + body);
    (void)send_all(client, reply, sizeof(reply) - 1);
  } else {
    unsigned char scratch[16384];
    for (;;) {
      ssize_t received = recv(client, scratch, sizeof(scratch), 0);
      if (received < 0) {
        if (errno == EINTR)
          continue;
        perror("peer: length: recv");
        close(client);
        return -1;
      }
      if (received == 0)
        break;
      body += (size_t)received;
      if (!responded && body >= declared) {
        /* The writer may already be gone once it has refused its own body, so a failed send is
         * not this peer's failure; the report and settle rows are the observation that matters. */
        (void)send_all(client, reply, sizeof(reply) - 1);
        responded = 1;
      }
    }
    report_bytes(1, head_length + body);
  }
  shutdown(client, SHUT_WR);
  close(client);
  report_settled();
  return 0;
}

/* Serve a reusable-connection report mode. */
static int serve_report(int listener, const char *mode) {
  if (strcmp(mode, "overlap") == 0)
    return serve_overlap(listener);

  if (strcmp(mode, "length") == 0)
    return serve_length(listener);

  if (strcmp(mode, "close-before-release") == 0) {
    int client = accept_client(listener);
    if (client < 0)
      return -1;
    report_accept(1);
    if (read_and_report(client, 1, 1) != 0) {
      close(client);
      return -1;
    }
    struct linger abortive;
    abortive.l_onoff = 1;
    abortive.l_linger = 0;
    if (setsockopt(client, SOL_SOCKET, SO_LINGER, &abortive,
                   sizeof(abortive)) != 0) {
      perror("peer: close-before-release: SO_LINGER");
      close(client);
      return -1;
    }
    /* The reset is sent by this close; the marker follows it so a driver never confuses "about
     * to close" with "already closed". */
    close(client);
    printf("RESET\n");
    fflush(stdout);
    report_settled();
    return 0;
  }

  if (strcmp(mode, "keepalive") == 0) {
    int client = accept_client(listener);
    if (client < 0)
      return -1;
    report_accept(1);
    struct head_reader reader;
    memset(&reader, 0, sizeof(reader));
    for (int ordinal = 1; ordinal <= 2; ordinal++) {
      unsigned char head[HEAD_CAP];
      size_t head_length = 0;
      if (read_head_buffered(client, &reader, head, &head_length) != 0) {
        fprintf(stderr, "peer: accept 1 request %d did not arrive\n", ordinal);
        close(client);
        return -1;
      }
      report_request(1, ordinal, head, head_length);
      if (send_fixed(client, 0) != 0) {
        close(client);
        return -1;
      }
    }
    report_bytes(1, reader.total);
    shutdown(client, SHUT_WR);
    close(client);
    report_settled();
    return 0;
  }

  if (strcmp(mode, "closeheader") == 0) {
    for (int carrier = 1; carrier <= 2; carrier++) {
      int client = accept_client(listener);
      if (client < 0)
        return -1;
      report_accept(carrier);
      int failed = read_and_report(client, carrier, 1) != 0 ||
                   send_fixed(client, carrier == 1) != 0;
      shutdown(client, SHUT_WR);
      close(client);
      if (failed)
        return -1;
    }
    report_settled();
    return 0;
  }

  if (strcmp(mode, "closedelim") == 0) {
    static const char first[] = "HTTP/1.1 200 OK\r\n\r\nclose-delimited";
    for (int carrier = 1; carrier <= 2; carrier++) {
      int client = accept_client(listener);
      if (client < 0)
        return -1;
      report_accept(carrier);
      if (read_and_report(client, carrier, 1) != 0) {
        close(client);
        return -1;
      }
      int failed = carrier == 1 ? send_all(client, first, sizeof(first) - 1)
                                : send_fixed(client, 0);
      shutdown(client, SHUT_WR);
      close(client);
      if (failed != 0)
        return -1;
    }
    report_settled();
    return 0;
  }

  if (strcmp(mode, "guard") == 0) {
    int client = accept_client(listener);
    if (client < 0)
      return -1;
    report_accept(1);
    unsigned char buffer[HEAD_CAP];
    size_t begin = 0;
    size_t end = 0;
    size_t total = 0;
    int ordinal = 0;
    int socket_open = 1;
    int end_seen = 0;
    while (!(end_seen && !socket_open)) {
      struct pollfd ready[2];
      ready[0].fd = socket_open ? client : -1;
      ready[0].events = POLLIN;
      ready[0].revents = 0;
      ready[1].fd = end_seen ? -1 : STDIN_FILENO;
      ready[1].events = POLLIN;
      ready[1].revents = 0;
      int polled = poll(ready, 2, -1);
      if (polled < 0) {
        if (errno == EINTR)
          continue;
        perror("peer: poll");
        return -1;
      }
      if (socket_open && ready[0].revents != 0) {
        if (end == sizeof(buffer)) {
          if (begin == 0) {
            fprintf(stderr, "peer: guarded carrier exceeded the head bound\n");
            return -1;
          }
          memmove(buffer, buffer + begin, end - begin);
          end -= begin;
          begin = 0;
        }
        ssize_t received = recv(client, buffer + end, sizeof(buffer) - end, 0);
        if (received < 0) {
          if (errno == EINTR)
            continue;
          perror("peer: recv");
          return -1;
        }
        if (received == 0) {
          socket_open = 0;
        } else {
          end += (size_t)received;
          total += (size_t)received;
          /* Report each complete head as it arrives; a partial head stays buffered and still
           * counts toward the carrier's byte total. */
          for (;;) {
            size_t head_end = 0;
            int found = 0;
            for (size_t i = begin + 3; i < end; i++) {
              if (buffer[i - 3] == '\r' && buffer[i - 2] == '\n' &&
                  buffer[i - 1] == '\r' && buffer[i] == '\n') {
                head_end = i + 1;
                found = 1;
                break;
              }
            }
            if (!found)
              break;
            ordinal++;
            report_request(1, ordinal, buffer + begin, head_end - begin);
            begin = head_end;
          }
        }
      }
      if (!end_seen && ready[1].revents != 0) {
        char chunk[32];
        ssize_t read_bytes = read(STDIN_FILENO, chunk, sizeof(chunk));
        if (read_bytes < 0) {
          if (errno == EINTR)
            continue;
          perror("peer: read");
          return -1;
        }
        if (read_bytes == 0 ||
            memchr(chunk, '\n', (size_t)read_bytes) != NULL)
          end_seen = 1;
      }
    }
    report_bytes(1, total);
    close(client);
    report_settled();
    return 0;
  }

  fprintf(stderr, "peer: unknown report mode %s\n", mode);
  return -1;
}

static int is_report_mode(const char *mode) {
  return strcmp(mode, "keepalive") == 0 || strcmp(mode, "closeheader") == 0 ||
         strcmp(mode, "closedelim") == 0 || strcmp(mode, "guard") == 0 ||
         strcmp(mode, "overlap") == 0 || strcmp(mode, "length") == 0 ||
         strcmp(mode, "close-before-release") == 0;
}

static int serve(int client, const char *mode) {
  unsigned char head[HEAD_CAP];
  size_t head_length = 0;
  size_t total = 0;
  if (strcmp(mode, "stream") == 0) {
    if (read_head_exact(client, head, sizeof(head), &head_length) != 0) {
      fprintf(stderr, "peer: the request head did not arrive\n");
      return -1;
    }
    report_accept(1);
    report_request(1, 1, head, head_length);
    int chunked = header_present(head, head_length, "Transfer-Encoding:");
    if (chunked) {
      if (read_chunked_request(client, 1) != 0)
        return -1;
    } else {
      size_t body_length = content_length(head, head_length);
      if (body_length > BODY_CAP) {
        fprintf(stderr, "peer: the request body is larger than the peer's bound\n");
        return -1;
      }
      if (body_length > 0) {
        unsigned char *body = malloc(body_length);
        if (body == NULL || read_exact(client, body, body_length) != 0) {
          free(body);
          fprintf(stderr, "peer: the request body did not arrive\n");
          return -1;
        }
        free(body);
      }
    }
    static const char reply[] =
        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    if (send_all(client, reply, sizeof(reply) - 1) != 0)
      return -1;
    report_settled();
    return 0;
  }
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

/* The raw local control client for the overlong-length case. It connects to the guard peer the
 * driver started, sends one request head declaring five body bytes followed by seven, and ends the
 * write side so the guard observes EOF. The extra two bytes are the positive control the guard's
 * report must detect; no shell utility and no public network are involved. */
static int run_control_client(const char *port_text) {
  char *end = NULL;
  unsigned long port = strtoul(port_text, &end, 10);
  if (end == port_text || end == NULL || *end != '\0' || port == 0 ||
      port > 65535) {
    fprintf(stderr, "peer: control-client: invalid port %s\n", port_text);
    return 2;
  }
  int client = socket(AF_INET, SOCK_STREAM, 0);
  if (client < 0) {
    perror("peer: control-client: socket");
    return 1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons((unsigned short)port);
  if (connect(client, (struct sockaddr *)&address, sizeof(address)) != 0) {
    perror("peer: control-client: connect");
    close(client);
    return 1;
  }
  static const char head[] = "POST /control HTTP/1.1\r\n"
                             "Host: 127.0.0.1\r\n"
                             "Content-Length: 5\r\n"
                             "\r\n";
  static const unsigned char body[] = {0x41, 0x00, 0xFF, 0x42,
                                       0x43, 0xDE, 0xAD};
  int failed = send_all(client, head, sizeof(head) - 1) != 0 ||
               send_all(client, body, sizeof(body)) != 0;
  if (shutdown(client, SHUT_WR) != 0) {
    perror("peer: control-client: shutdown");
    failed = 1;
  }
  close(client);
  return failed ? 1 : 0;
}

int main(int argc, char **argv) {
  if (argc == 3 && strcmp(argv[1], "control-client") == 0) {
    signal(SIGPIPE, SIG_IGN);
    return run_control_client(argv[2]);
  }
  if (argc != 2) {
    fprintf(stderr,
            "usage: %s normal|chunked|close|echo|head|reset|request|keepalive|"
            "closeheader|closedelim|guard|length|overlap|close-before-release|"
            "control-client <port>\n",
            argv[0]);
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

  if (is_report_mode(argv[1])) {
    int status = serve_report(listener, argv[1]);
    close(listener);
    return status == 0 ? 0 : 1;
  }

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
