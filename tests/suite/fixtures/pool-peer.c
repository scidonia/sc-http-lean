/*
 * The loopback peer for the pooled-transport suite cases.
 *
 * Usage: pool-peer <fixtures-directory>
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, then accepts connections until it
 * is killed. Each accepted connection is served on a detached thread that keeps reading request
 * heads on that connection, so a persistent response can carry a second exchange. Every response
 * is read from a tracked file under <fixtures-directory>/pool-responses/; nothing is generated and
 * no public network is used.
 *
 * Structured events on stdout, one line each, in occurrence order:
 *   ACCEPT <accept-id>
 *   REQUEST <accept-id> <ordinal> <target>
 *   CLOSE <accept-id>            the client ended the connection (EOF observed by the peer)
 *   ERROR <detail>               the peer aborted an operation
 *
 * Diagnostics go to stderr, never to the event stream: a response file that cannot be opened
 * reports its path and reason, and a connection whose serving fails reports one
 * `pool-peer: serve_connection failed` line naming its accept ID. The harness drains stderr
 * while the peer runs and reports captured diagnostics as a failing cleanup.
 *
 * Request targets:
 *   /fixed                   fixed.http, persistent
 *   /fixed2                  fixed.http, persistent
 *   /chunked                 chunked.http, persistent
 *   /head                    head-content-length.http, persistent
 *   /until-close             until-close.http, peer closes
 *   /duplicate-length        duplicate-content-length.http, peer closes
 *   /incomplete-fixed        incomplete-fixed.http, peer closes
 *   /incomplete-chunked      incomplete-chunked.http, peer closes
 *   /http10-default          http10-default.http, persistent
 *   /http10-keepalive        http10-keepalive.http, persistent
 *   /unsupported-version     unsupported-version.http, persistent
 *   /connection-close        connection-close.http, persistent
 *   /concurrent              concurrent-fixed.http, persistent, arrival barrier
 *   /later                   fixed.http, persistent
 *   /a-fixed, /a-fixed2      fixed.http, persistent
 *   /b-fixed, /b-fixed2      fixed.http, persistent
 *
 * The `/concurrent` target is a deterministic arrival barrier: it records the distinct accept
 * IDs that asked for it and releases every waiter only once two distinct accepts have arrived,
 * so both concurrent client runs are accepted before either response is sent. The barrier waits
 * on its condition variable with a ten-second monotonic deadline; on timeout, or when the peer
 * shuts down, it aborts and broadcasts every waiter and emits one `ERROR` record instead of
 * waiting forever. No assertion measures elapsed time. An unknown target gets an empty 404
 * response.
 *
 * The peer is a test fixture: it is always stopped by the suite, which reaps the process and
 * removes the temporary binary directory.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define HEAD_CAP 65536u
#define FILE_CAP (1024u * 1024u)
#define BARRIER_SLOTS 8
#define BARRIER_TIMEOUT_SECONDS 10

struct shared {
  pthread_mutex_t mutex;
  pthread_cond_t cond;
  int next_accept;
  int barrier_ids[BARRIER_SLOTS];
  int barrier_count;
  int barrier_aborted;
};

struct connection {
  int fd;
  const char *fixtures_dir;
  struct shared *shared;
  int accept_id;
  int ordinal;
};

struct route {
  const char *target;
  const char *file;
  int close_after;
  int barrier;
};

static const struct route routes[] = {
  {"/fixed", "fixed.http", 0, 0},
  {"/fixed2", "fixed.http", 0, 0},
  {"/chunked", "chunked.http", 0, 0},
  {"/head", "head-content-length.http", 0, 0},
  {"/until-close", "until-close.http", 1, 0},
  {"/duplicate-length", "duplicate-content-length.http", 1, 0},
  {"/incomplete-fixed", "incomplete-fixed.http", 1, 0},
  {"/incomplete-chunked", "incomplete-chunked.http", 1, 0},
  {"/http10-default", "http10-default.http", 0, 0},
  {"/http10-keepalive", "http10-keepalive.http", 0, 0},
  {"/unsupported-version", "unsupported-version.http", 0, 0},
  {"/connection-close", "connection-close.http", 0, 0},
  {"/concurrent", "concurrent-fixed.http", 0, 1},
  {"/later", "fixed.http", 0, 0},
  {"/a-fixed", "fixed.http", 0, 0},
  {"/a-fixed2", "fixed.http", 0, 0},
  {"/b-fixed", "fixed.http", 0, 0},
  {"/b-fixed2", "fixed.http", 0, 0},
};

static void emit(struct shared *shared, const char *format, ...) {
  va_list arguments;
  pthread_mutex_lock(&shared->mutex);
  va_start(arguments, format);
  vprintf(format, arguments);
  va_end(arguments);
  fflush(stdout);
  pthread_mutex_unlock(&shared->mutex);
}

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

static const struct route *find_route(const char *target) {
  size_t count = sizeof routes / sizeof routes[0];
  for (size_t i = 0; i < count; i++) {
    if (strcmp(target, routes[i].target) == 0)
      return &routes[i];
  }
  return NULL;
}

static int send_fixture(int fd, const char *fixtures_dir, const char *name) {
  char path[4096];
  int length = snprintf(path, sizeof path, "%s/pool-responses/%s", fixtures_dir, name);
  if (length < 0 || (size_t)length >= sizeof path)
    return -1;
  FILE *file = fopen(path, "rb");
  if (file == NULL) {
    fprintf(stderr, "pool-peer: cannot open fixture %s: %s\n", path, strerror(errno));
    return -1;
  }
  if (fseek(file, 0, SEEK_END) != 0) {
    fclose(file);
    return -1;
  }
  long size = ftell(file);
  if (size < 0 || (unsigned long)size > FILE_CAP) {
    fclose(file);
    fprintf(stderr, "pool-peer: fixture %s is not a readable small file\n", path);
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

/* Abort the barrier and wake every waiter. Used when the peer shuts down. */
static void barrier_abort(struct shared *shared) {
  int announce = 0;
  pthread_mutex_lock(&shared->mutex);
  if (!shared->barrier_aborted) {
    shared->barrier_aborted = 1;
    announce = 1;
    pthread_cond_broadcast(&shared->cond);
  }
  pthread_mutex_unlock(&shared->mutex);
  if (announce)
    emit(shared, "ERROR barrier-shutdown\n");
}

/* Block this connection until two distinct accepts have asked for `/concurrent`. The condition
 * is a count under the shared mutex, so the release is ordered by arrival, not by time. The wait
 * is bounded by a ten-second monotonic deadline: a timeout aborts the barrier, broadcasts every
 * waiter, and emits one explicit failure record. A shutdown uses the same abort path. */
static int barrier_wait(struct shared *shared, int accept_id) {
  struct timespec deadline;
  if (clock_gettime(CLOCK_MONOTONIC, &deadline) != 0)
    return -1;
  deadline.tv_sec += BARRIER_TIMEOUT_SECONDS;

  int announce_timeout = 0;
  int aborted = 0;
  pthread_mutex_lock(&shared->mutex);
  if (shared->barrier_aborted) {
    pthread_mutex_unlock(&shared->mutex);
    return -1;
  }
  int known = 0;
  for (int i = 0; i < shared->barrier_count; i++) {
    if (shared->barrier_ids[i] == accept_id)
      known = 1;
  }
  if (!known && shared->barrier_count < BARRIER_SLOTS) {
    shared->barrier_ids[shared->barrier_count++] = accept_id;
    if (shared->barrier_count >= 2)
      pthread_cond_broadcast(&shared->cond);
  }
  while (shared->barrier_count < 2 && !shared->barrier_aborted) {
    int status = pthread_cond_timedwait(&shared->cond, &shared->mutex, &deadline);
    if (status == ETIMEDOUT) {
      if (!shared->barrier_aborted) {
        shared->barrier_aborted = 1;
        announce_timeout = 1;
        pthread_cond_broadcast(&shared->cond);
      }
      break;
    }
  }
  aborted = shared->barrier_aborted || shared->barrier_count < 2;
  pthread_mutex_unlock(&shared->mutex);
  if (announce_timeout)
    emit(shared, "ERROR barrier-timeout\n");
  return aborted ? -1 : 0;
}

static int serve_connection(struct connection *connection) {
  for (;;) {
    unsigned char head[HEAD_CAP];
    size_t used = 0;
    if (read_head(connection->fd, head, sizeof head, &used) != 0) {
      emit(connection->shared, "CLOSE %d\n", connection->accept_id);
      return 0;
    }
    char method[16];
    char target[2048];
    if (sscanf((const char *)head, "%15s %2047s", method, target) != 2)
      return -1;
    (void)method;
    connection->ordinal++;
    emit(connection->shared, "REQUEST %d %d %s\n",
         connection->accept_id, connection->ordinal, target);
    const struct route *route = find_route(target);
    if (route == NULL) {
      static const char notFound[] =
          "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
      return send_all(connection->fd, notFound, sizeof notFound - 1);
    }
    if (route->barrier && barrier_wait(connection->shared, connection->accept_id) != 0)
      return -1;
    if (send_fixture(connection->fd, connection->fixtures_dir, route->file) != 0)
      return -1;
    if (route->close_after)
      return 0;
  }
}

static void *serve_thread(void *argument) {
  struct connection *connection = argument;
  if (serve_connection(connection) != 0) {
    fprintf(stderr, "pool-peer: serve_connection failed on accept %d\n",
            connection->accept_id);
    fflush(stderr);
  }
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
    perror("pool-peer: socket");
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
    perror("pool-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 16) != 0) {
    perror("pool-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("pool-peer: getsockname");
    close(listener);
    return 1;
  }

  struct shared shared;
  memset(&shared, 0, sizeof shared);
  pthread_mutex_init(&shared.mutex, NULL);
  pthread_condattr_t condition_attributes;
  if (pthread_condattr_init(&condition_attributes) != 0) {
    perror("pool-peer: condition attributes");
    close(listener);
    return 1;
  }
  if (pthread_condattr_setclock(&condition_attributes, CLOCK_MONOTONIC) != 0) {
    perror("pool-peer: monotonic condition clock");
    pthread_condattr_destroy(&condition_attributes);
    close(listener);
    return 1;
  }
  if (pthread_cond_init(&shared.cond, &condition_attributes) != 0) {
    perror("pool-peer: condition variable");
    pthread_condattr_destroy(&condition_attributes);
    close(listener);
    return 1;
  }
  pthread_condattr_destroy(&condition_attributes);
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  for (;;) {
    int fd = accept(listener, NULL, NULL);
    if (fd < 0) {
      if (errno == EINTR)
        continue;
      perror("pool-peer: accept");
      break;
    }
    struct connection *connection = malloc(sizeof *connection);
    if (connection == NULL) {
      close(fd);
      continue;
    }
    pthread_mutex_lock(&shared.mutex);
    int accept_id = ++shared.next_accept;
    pthread_mutex_unlock(&shared.mutex);
    connection->fd = fd;
    connection->fixtures_dir = argv[1];
    connection->shared = &shared;
    connection->accept_id = accept_id;
    connection->ordinal = 0;
    emit(&shared, "ACCEPT %d\n", accept_id);
    pthread_t thread;
    if (pthread_create(&thread, NULL, serve_thread, connection) != 0) {
      close(fd);
      free(connection);
      continue;
    }
    pthread_detach(thread);
  }

  barrier_abort(&shared);
  close(listener);
  return 0;
}
