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
 *   /fixed             responses/fixed.http
 *   /chunked           responses/chunked.http
 *   /close             responses/close.http
 *   /nobody204         responses/nobody204.http
 *   /nobody304         responses/nobody304.http
 *   /head              responses/head.http
 *   /malformed         responses/malformed.http
 *   /redirect          responses/redirect.http
 *   /stall             read the request head, then read until the client closes and send nothing
 *   /early-head        send a complete final 200 head, then wait for an `/early-head-reset`
 *                      control before abortively closing the request connection
 *   /early-head-reset  abortively close every armed `/early-head` connection and acknowledge only
 *                      after the close, so a client still writing its body sees a write failure
 *   /early-head-close  send a complete final 200 head, then read until the client ends the
 *                      carrier and count the observed close
 *   /early-head-close-wait
 *                      acknowledge only after the watched `/early-head-close` connection ended
 *   /source-control    send a complete final 200 head, then count the request-body bytes it
 *                      receives until the client ends the carrier or asks for a report
 *   /source-control-report
 *                      settle the watched `/source-control` connection and report its own body
 *                      byte count, its path, and whether the carrier ended with a close
 *   /stop-before-body  the same watched-body route, reported under its own path
 *   /stop-before-body-report
 *                      settle the watched `/stop-before-body` connection and report its own body
 *                      byte count, its path, and whether the carrier ended with a close
 *   /prefix-response   read exactly `PREFIX_BYTES` request-body bytes, wait for its report
 *                      control, then send the tracked chunked response with its body and trailer;
 *                      once the client half-closes, snapshot the unread request-body bytes with
 *                      `FIONREAD` and discard them with `shutdown(SHUT_RD)` (never `recv` after
 *                      the prefix)
 *   /prefix-response-report
 *                      wait for the watched `/prefix-response` connection to read its prefix,
 *                      release that connection's response, and acknowledge only after the whole
 *                      response was written, reporting the target path and the prefix byte count
 *   /prefix-response-queue-report
 *                      wait for the watched `/prefix-response` connection's half-close snapshot,
 *                      reporting the target path, the prefix byte count and the number of request
 *                      bytes still queued beyond the prefix
 *
 * An unknown target gets an empty 404 response. The peer is a test fixture: it is always stopped
 * by the suite, which reaps the process and removes the temporary binary directory.
 */

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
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

/* The early-head handshake. `released` counts reset controls, `taken` counts the armed
 * connections a control released, and `closed` counts the abortive closes that completed. A
 * control waits until `closed` reaches `released`, which is what orders its acknowledgement after
 * the reset the client's later body write must observe. Protected by one mutex and one condition
 * variable; no connection field is touched outside it. */
static pthread_mutex_t early_head_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t early_head_cond = PTHREAD_COND_INITIALIZER;
static unsigned early_head_released = 0;
static unsigned early_head_taken = 0;
static unsigned early_head_closed = 0;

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
 * request line can be parsed as a string. Only the head is consumed: the receive length is one
 * byte, so request-body bytes the client coalesced behind the head stay in the receive queue for
 * the route that reads them, and a route that snapshots unread bytes still sees them. */
static int read_head(int fd, unsigned char *buffer, size_t capacity, size_t *used_out) {
  size_t used = 0;
  while (used < capacity) {
    ssize_t received = recv(fd, buffer + used, 1, 0);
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

/* The early-head route. This route sends a complete final response after receiving request
 * headers and waits for explicit reset control; the case observes the head before the first
 * body-source pull, then sends reset before releasing the source so a later write sees the
 * reset. A zero-length response has no body to read, so the abortive close cannot compete as a
 * response-read failure. The reset control acknowledges only after the abortive close below,
 * and code 2 tells serve_thread to set SO_LINGER and count the close. */
static int serve_early_head(int fd) {
  static const char response[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
  if (send_all(fd, response, sizeof response - 1) != 0)
    return -1;
  pthread_mutex_lock(&early_head_mutex);
  while (early_head_released == early_head_taken)
    pthread_cond_wait(&early_head_cond, &early_head_mutex);
  early_head_taken++;
  pthread_mutex_unlock(&early_head_mutex);
  return 2;
}

/* The reset control. It releases every armed early-head connection and waits until each of them
 * has completed its abortive close before it acknowledges, so the client's acknowledgement does
 * not race the reset. */
static int release_early_head(int fd) {
  static const char acknowledged[] =
      "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
  pthread_mutex_lock(&early_head_mutex);
  early_head_released++;
  pthread_cond_broadcast(&early_head_cond);
  while (early_head_closed < early_head_released)
    pthread_cond_wait(&early_head_cond, &early_head_mutex);
  pthread_mutex_unlock(&early_head_mutex);
  return send_all(fd, acknowledged, sizeof acknowledged - 1);
}

/* The observed-close route. After the complete final head it reads until the client releases the
 * carrier, then counts the observation. A wait control acknowledges only once the count reaches
 * the control's own sequence, so the caller's witness is ordered after the close rather than
 * guessed with a clock. Protected by one mutex and one condition variable. */
static pthread_mutex_t observe_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t observe_cond = PTHREAD_COND_INITIALIZER;
static unsigned close_wait_sequence = 0;
static unsigned close_observed = 0;

static int serve_early_head_close(int fd) {
  static const char response[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
  if (send_all(fd, response, sizeof response - 1) != 0)
    return -1;
  unsigned char sink[4096];
  for (;;) {
    ssize_t received = recv(fd, sink, sizeof sink, 0);
    if (received > 0)
      continue;
    if (received < 0 && errno == EINTR)
      continue;
    break;
  }
  pthread_mutex_lock(&observe_mutex);
  close_observed++;
  pthread_cond_broadcast(&observe_cond);
  pthread_mutex_unlock(&observe_mutex);
  return 0;
}

static int serve_early_head_close_wait(int fd) {
  static const char acknowledged[] =
      "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
  pthread_mutex_lock(&observe_mutex);
  unsigned expected = ++close_wait_sequence;
  while (close_observed < expected)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  pthread_mutex_unlock(&observe_mutex);
  return send_all(fd, acknowledged, sizeof acknowledged - 1);
}

/* The counted-body routes. Each watched request names its own path, and a report for that path
 * returns the count observed for its own watched connection, so a byte count is never aggregated
 * across paths. A settle byte wakes a target that is waiting for a body byte that will never
 * arrive; the target then drains whatever it received before it records the count. */
#define BODY_PATHS 2u
#define BODY_TARGETS 16u
static int settle_pipe[2] = {-1, -1};
static unsigned body_armed[BODY_PATHS];
static unsigned body_finished[BODY_PATHS];
static unsigned body_bytes[BODY_PATHS][BODY_TARGETS];
static unsigned body_saw_close[BODY_PATHS][BODY_TARGETS];
static unsigned body_reports[BODY_PATHS];

static const char *body_path_name(unsigned path) {
  return path == 0 ? "/source-control" : "/stop-before-body";
}

static int serve_body_target(int fd, unsigned path) {
  static const char response[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
  unsigned char sink[4096];
  if (send_all(fd, response, sizeof response - 1) != 0)
    return -1;

  pthread_mutex_lock(&observe_mutex);
  unsigned index = body_armed[path]++;
  pthread_cond_broadcast(&observe_cond);
  pthread_mutex_unlock(&observe_mutex);
  if (index >= BODY_TARGETS)
    return -1;

  /* A control whose target already finished wrote no settle byte; drop any byte a previous
   * report left behind so this target cannot mistake it for its own wake. */
  char stale[64];
  while (read(settle_pipe[0], stale, sizeof stale) > 0) {
  }

  size_t total = 0;
  unsigned saw_close = 0;
  for (;;) {
    struct pollfd waiting[2];
    waiting[0].fd = fd;
    waiting[0].events = POLLIN;
    waiting[0].revents = 0;
    waiting[1].fd = settle_pipe[0];
    waiting[1].events = POLLIN;
    waiting[1].revents = 0;
    int ready = poll(waiting, 2, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      break;
    }
    if (waiting[1].revents & (POLLIN | POLLHUP)) {
      char drained[64];
      while (read(settle_pipe[0], drained, sizeof drained) > 0) {
      }
      /* Every byte the client wrote before it asked for the report is already queued, so one
       * nonblocking drain sees all of it and no further byte can arrive. */
      for (;;) {
        ssize_t received = recv(fd, sink, sizeof sink, MSG_DONTWAIT);
        if (received > 0) {
          total += (size_t)received;
          continue;
        }
        if (received == 0)
          saw_close = 1;
        break;
      }
      break;
    }
    if (waiting[0].revents & (POLLIN | POLLHUP | POLLERR)) {
      ssize_t received = recv(fd, sink, sizeof sink, 0);
      if (received > 0) {
        total += (size_t)received;
        continue;
      }
      if (received < 0 && errno == EINTR)
        continue;
      if (received == 0)
        saw_close = 1;
      break;
    }
  }

  pthread_mutex_lock(&observe_mutex);
  body_bytes[path][index] = (unsigned)total;
  body_saw_close[path][index] = saw_close;
  body_finished[path] = index + 1;
  pthread_cond_broadcast(&observe_cond);
  pthread_mutex_unlock(&observe_mutex);
  return 0;
}

static int serve_body_report(int fd, unsigned path) {
  pthread_mutex_lock(&observe_mutex);
  unsigned expected = ++body_reports[path];
  while (body_armed[path] < expected)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  unsigned index = expected - 1;
  int finished = body_finished[path] > index;
  pthread_mutex_unlock(&observe_mutex);

  if (!finished) {
    char settle = 1;
    ssize_t settled = write(settle_pipe[1], &settle, 1);
    (void)settled;
  }

  pthread_mutex_lock(&observe_mutex);
  while (body_finished[path] <= index)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  unsigned count = body_bytes[path][index];
  unsigned saw = body_saw_close[path][index];
  pthread_mutex_unlock(&observe_mutex);

  char body[32];
  int body_length = snprintf(body, sizeof body, "%u", count);
  char response[256];
  int length = snprintf(response, sizeof response,
      "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n"
      "X-Peer-Target: %s\r\nX-Peer-Saw-Close: %s\r\n\r\n%s",
      body_length, body_path_name(path), saw ? "yes" : "no", body);
  if (length < 0 || (size_t)length >= sizeof response)
    return -1;
  return send_all(fd, response, (size_t)length);
}

/* The bounded-prefix route. The target reads exactly `PREFIX_BYTES` request-body bytes and then
 * waits for its own report control, which is what makes the response arrive only after the client
 * has entered its next source pull rather than racing it. The report control releases that
 * response and acknowledges only after it was written, so the caller's observation is ordered
 * after the response. After the client half-closes its writing side, the target waits for
 * `POLLRDHUP` without reading, snapshots the bytes still queued with `FIONREAD`, and discards them
 * with `shutdown(SHUT_RD)`: a request-body byte written after the response is therefore observable
 * as a queued count without the peer ever consuming it. Protected by the shared observation mutex
 * and condition variable. */
#define PREFIX_BYTES 4u
#define PREFIX_TARGETS 16u
static unsigned prefix_armed;
static unsigned prefix_read_finished[PREFIX_TARGETS];
static unsigned prefix_read_bytes[PREFIX_TARGETS];
static unsigned prefix_queue_finished[PREFIX_TARGETS];
static unsigned prefix_queue_bytes[PREFIX_TARGETS];
static unsigned prefix_released;
static unsigned prefix_sent;
static unsigned prefix_reports;
static unsigned prefix_queue_reports;

/* Wait for the client's write half to close without reading a body byte, then count and discard
 * what is still queued. `POLLRDHUP` reports the half-close; `FIONREAD` reports exactly the bytes a
 * read would return; `shutdown(SHUT_RD)` drops them so the connection can be closed cleanly. */
static int prefix_queue_after_half_close(int fd) {
  struct pollfd socket = {.fd = fd, .events = POLLRDHUP, .revents = 0};
  for (;;) {
    int ready = poll(&socket, 1, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    if (socket.revents & (POLLRDHUP | POLLHUP | POLLERR | POLLNVAL))
      break;
  }
  int queued = 0;
  if (ioctl(fd, FIONREAD, &queued) < 0)
    return -1;
  if (queued < 0)
    queued = 0;
  (void)shutdown(fd, SHUT_RD);
  return queued;
}

static int serve_prefix_response(int fd, const char *fixtures_dir) {
  pthread_mutex_lock(&observe_mutex);
  unsigned index = prefix_armed++;
  pthread_cond_broadcast(&observe_cond);
  pthread_mutex_unlock(&observe_mutex);
  if (index >= PREFIX_TARGETS)
    return -1;

  unsigned char sink[PREFIX_BYTES];
  size_t total = 0;
  while (total < PREFIX_BYTES) {
    ssize_t received = recv(fd, sink + total, PREFIX_BYTES - total, 0);
    if (received <= 0)
      break;
    total += (size_t)received;
  }

  pthread_mutex_lock(&observe_mutex);
  prefix_read_bytes[index] = (unsigned)total;
  prefix_read_finished[index] = 1;
  pthread_cond_broadcast(&observe_cond);
  while (prefix_released <= index)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  pthread_mutex_unlock(&observe_mutex);

  if (send_fixture(fd, fixtures_dir, "chunked.http") != 0)
    return -1;

  pthread_mutex_lock(&observe_mutex);
  prefix_sent = index + 1;
  pthread_cond_broadcast(&observe_cond);
  pthread_mutex_unlock(&observe_mutex);

  int queued = prefix_queue_after_half_close(fd);
  if (queued < 0)
    return -1;

  pthread_mutex_lock(&observe_mutex);
  prefix_queue_bytes[index] = (unsigned)queued;
  prefix_queue_finished[index] = 1;
  pthread_cond_broadcast(&observe_cond);
  pthread_mutex_unlock(&observe_mutex);
  return 0;
}

static int serve_prefix_report(int fd) {
  pthread_mutex_lock(&observe_mutex);
  unsigned expected = ++prefix_reports;
  while (prefix_armed < expected)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  unsigned index = expected - 1;
  while (!prefix_read_finished[index])
    pthread_cond_wait(&observe_cond, &observe_mutex);
  unsigned count = prefix_read_bytes[index];
  prefix_released = index + 1;
  pthread_cond_broadcast(&observe_cond);
  while (prefix_sent <= index)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  pthread_mutex_unlock(&observe_mutex);

  char body[32];
  int body_length = snprintf(body, sizeof body, "%u", count);
  char response[256];
  int length = snprintf(response, sizeof response,
      "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n"
      "X-Peer-Target: /prefix-response\r\nX-Peer-Prefix: %u\r\n\r\n%s",
      body_length, count, body);
  if (length < 0 || (size_t)length >= sizeof response)
    return -1;
  return send_all(fd, response, (size_t)length);
}

static int serve_prefix_queue_report(int fd) {
  pthread_mutex_lock(&observe_mutex);
  unsigned expected = ++prefix_queue_reports;
  while (prefix_armed < expected)
    pthread_cond_wait(&observe_cond, &observe_mutex);
  unsigned index = expected - 1;
  while (!prefix_read_finished[index] || !prefix_queue_finished[index])
    pthread_cond_wait(&observe_cond, &observe_mutex);
  unsigned prefix = prefix_read_bytes[index];
  unsigned queued = prefix_queue_bytes[index];
  pthread_mutex_unlock(&observe_mutex);

  char body[64];
  int body_length = snprintf(body, sizeof body, "%u %u", prefix, queued);
  char response[320];
  int length = snprintf(response, sizeof response,
      "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n"
      "X-Peer-Target: /prefix-response\r\nX-Peer-Prefix: %u\r\nX-Peer-Queued: %u\r\n\r\n%s",
      body_length, prefix, queued, body);
  if (length < 0 || (size_t)length >= sizeof response)
    return -1;
  return send_all(fd, response, (size_t)length);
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
  if (strcmp(target, "/early-head") == 0)
    return serve_early_head(fd);
  if (strcmp(target, "/early-head-reset") == 0)
    return release_early_head(fd);
  if (strcmp(target, "/early-head-close") == 0)
    return serve_early_head_close(fd);
  if (strcmp(target, "/early-head-close-wait") == 0)
    return serve_early_head_close_wait(fd);
  if (strcmp(target, "/source-control") == 0)
    return serve_body_target(fd, 0);
  if (strcmp(target, "/stop-before-body") == 0)
    return serve_body_target(fd, 1);
  if (strcmp(target, "/source-control-report") == 0)
    return serve_body_report(fd, 0);
  if (strcmp(target, "/stop-before-body-report") == 0)
    return serve_body_report(fd, 1);
  if (strcmp(target, "/prefix-response") == 0)
    return serve_prefix_response(fd, fixtures_dir);
  if (strcmp(target, "/prefix-response-report") == 0)
    return serve_prefix_report(fd);
  if (strcmp(target, "/prefix-response-queue-report") == 0)
    return serve_prefix_queue_report(fd);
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
  int phase = serve_connection(connection->fd, connection->fixtures_dir);
  if (phase == 2) {
    struct linger abortive;
    abortive.l_onoff = 1;
    abortive.l_linger = 0;
    (void)setsockopt(connection->fd, SOL_SOCKET, SO_LINGER, &abortive, sizeof abortive);
  }
  close(connection->fd);
  if (phase == 2) {
    pthread_mutex_lock(&early_head_mutex);
    early_head_closed++;
    pthread_cond_broadcast(&early_head_cond);
    pthread_mutex_unlock(&early_head_mutex);
  }
  free(connection);
  return NULL;
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <fixtures-directory>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  if (pipe(settle_pipe) != 0) {
    perror("peer: pipe");
    return 1;
  }
  int settle_flags = fcntl(settle_pipe[0], F_GETFL, 0);
  if (settle_flags >= 0)
    (void)fcntl(settle_pipe[0], F_SETFL, settle_flags | O_NONBLOCK);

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
