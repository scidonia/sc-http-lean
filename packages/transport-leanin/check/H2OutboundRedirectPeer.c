/*
  A loopback HTTP/2 peer for the outbound redirect-following behavior contract.

  Usage: redirect-peer <mode>

  The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, accepts connections on one
  detached thread per connection, serves the scripted HTTP/2 exchange its mode names, and records
  every accept and every received request path. When a connection ends it prints one record line:

    DONE <connection-ordinal> <total-accepts> <path-count> <path>...

  It uses plaintext h2c only, requires no TLS library, validates nothing beyond the scripted paths,
  and never reads an interface other than loopback.

  Modes:
    redirect-chain           /hop/1 -> 302 Location /hop/2, /hop/2 -> 302 Location /hop/3,
                             /hop/3 -> 200 body `chain-final`
    redirect-cap             /a -> 302 Location /b, /b -> 302 Location /c,
                             /c -> 302 Location /d, /d -> 200 body `cap-final`
    redirect-asis            /not-modified -> 304 with Location /elsewhere,
                             /missing -> 404 with Location /elsewhere and body `missing`
    redirect-unrepresentable /bad -> 302 with the unrepresentable Location `http://`
    redirect-control         any path -> 200 body `ok`
    redirect-cross-authority two listeners: listener 1 /cross -> 302 Location
                             `http://dest.test:<p2>/final`, listener 2 /final -> 200 body
                             `cross-final`
    redirect-origin-rules    two listeners: listener 1 /same -> 302 Location
                             `HTTP://LOCALHOST:<p1>/next-same`, /next-same -> 200 body
                             `same-final`, /port -> 302 Location
                             `http://localhost:<p2>/next-port`; listener 2 /next-port -> 200 body
                             `port-final`
    redirect-scheme-unsupported /secure -> 302 Location `https://dest.test/final`

  The three new modes print `PORT <p1> <p2>` (two-listener modes) or `PORT <n>` (single-listener
  mode) and one `ACCEPT <ordinal>` line for each accepted connection before its `DONE` line, from
  a single poll-driven loop so the record preserves the order the connections were accepted and
  ended.

  HPACK blocks are literal without indexing (or indexed for exact static entries); responses use
  the static status entries and a literal without indexing Location field. No dynamic-table state
  is used.
*/

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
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

enum {
  FRAME_DATA = 0x0,
  FRAME_HEADERS = 0x1,
  FRAME_SETTINGS = 0x4
};

#define FLAG_END_STREAM 0x1
#define FLAG_END_HEADERS 0x4

typedef struct {
  const char *path;
  int status;
  const char *location;
  const char *body;
} ScriptedResponse;

typedef struct {
  int fd;
  size_t ordinal;
  const char *mode;
} ConnectionArgs;

static pthread_mutex_t record_lock = PTHREAD_MUTEX_INITIALIZER;
static size_t accepted_total = 0;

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

static int recv_exact(int fd, unsigned char *buffer, size_t length) {
  size_t used = 0;
  while (used < length) {
    ssize_t received = recv(fd, buffer + used, length - used, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    if (received == 0)
      return -1;
    used += (size_t)received;
  }
  return 0;
}

static size_t frame_length(const unsigned char header[9]) {
  return ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
}

/* Read one frame header and its payload. The payload buffer is heap-allocated and the caller
 * frees it. */
static int read_frame(int fd, unsigned char header[9], unsigned char **payload_out) {
  if (recv_exact(fd, header, 9) != 0)
    return -1;
  size_t length = frame_length(header);
  unsigned char *payload = malloc(length == 0 ? 1 : length);
  if (payload == NULL)
    return -1;
  if (length > 0 && recv_exact(fd, payload, length) != 0) {
    free(payload);
    return -1;
  }
  *payload_out = payload;
  return 0;
}

/* Consume the client preface and its SETTINGS frame. */
static int read_client_hello(int fd) {
  unsigned char preface[24];
  if (recv_exact(fd, preface, sizeof preface) != 0)
    return -1;
  unsigned char header[9];
  unsigned char *payload = NULL;
  if (read_frame(fd, header, &payload) != 0)
    return -1;
  free(payload);
  if (header[3] != FRAME_SETTINGS)
    return -1;
  return 0;
}

/* The 31-bit stream identifier a frame header names. */
static uint32_t frame_stream_id(const unsigned char header[9]) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

/* Send the server's empty initial SETTINGS frame. */
static int send_server_settings(int fd) {
  static const unsigned char settings[9] = {
    0x00, 0x00, 0x00, FRAME_SETTINGS, 0x00, 0x00, 0x00, 0x00, 0x00
  };
  return send_all(fd, settings, sizeof settings);
}

/* Append one frame to a contiguous outgoing buffer. */
static int append_frame(unsigned char *out, size_t *used, unsigned type, unsigned flags,
                        uint32_t stream_id, const unsigned char *payload, size_t length) {
  if (length > 0xffffffu)
    return -1;
  unsigned char *frame = out + *used;
  frame[0] = (unsigned char)((length >> 16) & 0xffu);
  frame[1] = (unsigned char)((length >> 8) & 0xffu);
  frame[2] = (unsigned char)(length & 0xffu);
  frame[3] = (unsigned char)type;
  frame[4] = (unsigned char)flags;
  frame[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  frame[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  frame[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  frame[8] = (unsigned char)(stream_id & 0xffu);
  if (length > 0)
    memcpy(frame + 9, payload, length);
  *used += 9 + length;
  return 0;
}

/* Decode an HPACK integer with a `prefix_bits`-bit prefix. */
static int read_integer(const unsigned char *block, size_t length, size_t *position,
                        unsigned prefix_bits, size_t *value_out) {
  if (*position >= length)
    return -1;
  unsigned mask = (1u << prefix_bits) - 1u;
  size_t value = block[*position] & mask;
  (*position)++;
  if (value < mask) {
    *value_out = value;
    return 0;
  }
  unsigned shift = 0;
  for (;;) {
    if (*position >= length)
      return -1;
    unsigned char octet = block[(*position)++];
    value += (size_t)(octet & 0x7fu) << shift;
    if ((octet & 0x80u) == 0)
      break;
    shift += 7;
    if (shift > 28)
      return -1;
  }
  *value_out = value;
  return 0;
}

/* Read an HPACK string literal. Huffman-coded strings are refused because the client encodes
 * request fields without Huffman coding. */
static int read_string(const unsigned char *block, size_t length, size_t *position,
                       const unsigned char **value_out, size_t *value_length_out) {
  if (*position >= length)
    return -1;
  int huffman = (block[*position] & 0x80u) != 0;
  size_t string_length = 0;
  if (read_integer(block, length, position, 7, &string_length) != 0)
    return -1;
  if (string_length > length - *position)
    return -1;
  *value_out = block + *position;
  *value_length_out = string_length;
  *position += string_length;
  return huffman ? -1 : 0;
}

/* The static :path entries the client can encode by exact index. */
static int copy_literal(char *out, size_t capacity, const unsigned char *bytes, size_t length) {
  if (length + 1 > capacity)
    return -1;
  memcpy(out, bytes, length);
  out[length] = '\0';
  return 0;
}

/* Decode the `:path` pseudo-header from a request HEADERS block. Returns 0 when a path was
 * found, -1 otherwise. */
static int decode_path(const unsigned char *block, size_t length, char *path_out,
                       size_t capacity) {
  size_t position = 0;
  int found = 0;
  while (position < length) {
    unsigned char first = block[position];
    if ((first & 0x80u) != 0) {
      size_t index = 0;
      if (read_integer(block, length, &position, 7, &index) != 0)
        return -1;
      if (index == 4 && !found) {
        if (copy_literal(path_out, capacity, (const unsigned char *)"/", 1) != 0)
          return -1;
        found = 1;
      } else if (index == 5 && !found) {
        const char *indexed = "/index.html";
        if (copy_literal(path_out, capacity, (const unsigned char *)indexed,
                         strlen(indexed)) != 0)
          return -1;
        found = 1;
      }
    } else if ((first & 0x40u) != 0) {
      size_t name_index = 0;
      int is_path;
      if (read_integer(block, length, &position, 6, &name_index) != 0)
        return -1;
      if (name_index == 0) {
        const unsigned char *name_bytes = NULL;
        size_t name_length = 0;
        if (read_string(block, length, &position, &name_bytes, &name_length) != 0)
          return -1;
        is_path = name_length == 5 && memcmp(name_bytes, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value_bytes = NULL;
      size_t value_length = 0;
      if (read_string(block, length, &position, &value_bytes, &value_length) != 0)
        return -1;
      if (is_path && !found && copy_literal(path_out, capacity, value_bytes, value_length) == 0)
        found = 1;
    } else if ((first & 0x20u) != 0) {
      size_t table_size = 0;
      if (read_integer(block, length, &position, 5, &table_size) != 0)
        return -1;
      (void)table_size;
    } else {
      size_t name_index = 0;
      int is_path;
      if (read_integer(block, length, &position, 4, &name_index) != 0)
        return -1;
      if (name_index == 0) {
        const unsigned char *name_bytes = NULL;
        size_t name_length = 0;
        if (read_string(block, length, &position, &name_bytes, &name_length) != 0)
          return -1;
        is_path = name_length == 5 && memcmp(name_bytes, ":path", 5) == 0;
      } else {
        is_path = name_index == 4 || name_index == 5;
      }
      const unsigned char *value_bytes = NULL;
      size_t value_length = 0;
      if (read_string(block, length, &position, &value_bytes, &value_length) != 0)
        return -1;
      if (is_path && !found && copy_literal(path_out, capacity, value_bytes, value_length) == 0)
        found = 1;
    }
  }
  return found ? 0 : -1;
}

/* Append a string literal to an HPACK block. */
static int append_string(unsigned char *out, size_t *used, size_t capacity, const char *text) {
  size_t length = strlen(text);
  if (length > 0x7fu)
    return -1;
  if (*used + 1 + length > capacity)
    return -1;
  out[*used] = (unsigned char)length;
  (*used)++;
  memcpy(out + *used, text, length);
  *used += length;
  return 0;
}

/* Build and send the scripted response on `stream_id`. */
static int send_response(int fd, uint32_t stream_id, const ScriptedResponse *response) {
  unsigned char block[512];
  size_t block_length = 0;
  unsigned status_index = 0;
  switch (response->status) {
  case 200: status_index = 8; break;
  case 204: status_index = 9; break;
  case 206: status_index = 10; break;
  case 304: status_index = 11; break;
  case 400: status_index = 12; break;
  case 404: status_index = 13; break;
  case 500: status_index = 14; break;
  default: status_index = 0; break;
  }
  if (status_index != 0) {
    block[block_length++] = (unsigned char)(0x80u | status_index);
  } else {
    char status_text[8];
    snprintf(status_text, sizeof status_text, "%d", response->status);
    block[block_length++] = 0x08; /* literal without indexing, static name :status index 8 */
    if (append_string(block, &block_length, sizeof block, status_text) != 0)
      return -1;
  }
  if (response->location != NULL && response->location[0] != '\0') {
    /* Literal without indexing, static name `location` index 46:
     * 4-bit prefix 15 then continuation 46 - 15 = 31. */
    if (block_length + 2 > sizeof block)
      return -1;
    block[block_length++] = 0x0f;
    block[block_length++] = 0x1f;
    if (append_string(block, &block_length, sizeof block, response->location) != 0)
      return -1;
  }
  size_t body_length = response->body != NULL ? strlen(response->body) : 0;
  unsigned char frames[1024];
  size_t used = 0;
  unsigned header_flags = FLAG_END_HEADERS;
  if (body_length == 0)
    header_flags |= FLAG_END_STREAM;
  if (append_frame(frames, &used, FRAME_HEADERS, header_flags, stream_id, block,
                   block_length) != 0)
    return -1;
  if (body_length > 0) {
    if (append_frame(frames, &used, FRAME_DATA, FLAG_END_STREAM, stream_id,
                     (const unsigned char *)response->body, body_length) != 0)
      return -1;
  }
  return send_all(fd, frames, used);
}

/* Choose the scripted response for `path` under `mode`. Returns NULL for an unscripted path in a
 * mode other than redirect-control. */
static const ScriptedResponse *select_response(const char *mode, const char *path) {
  static const ScriptedResponse chain_script[] = {
    {"/hop/1", 302, "/hop/2", "hop-1"},
    {"/hop/2", 302, "/hop/3", "hop-2"},
    {"/hop/3", 200, NULL, "chain-final"},
    {NULL, 0, NULL, NULL}
  };
  static const ScriptedResponse cap_script[] = {
    {"/a", 302, "/b", "cap-a"},
    {"/b", 302, "/c", "cap-b"},
    {"/c", 302, "/d", "cap-c"},
    {"/d", 200, NULL, "cap-final"},
    {NULL, 0, NULL, NULL}
  };
  static const ScriptedResponse asis_script[] = {
    {"/not-modified", 304, "/elsewhere", NULL},
    {"/missing", 404, "/elsewhere", "missing"},
    {NULL, 0, NULL, NULL}
  };
  static const ScriptedResponse unrepresentable_script[] = {
    {"/bad", 302, "http://", "bad-location"},
    {NULL, 0, NULL, NULL}
  };
  static const ScriptedResponse control_response = {NULL, 200, NULL, "ok"};
  const ScriptedResponse *table = NULL;
  if (strcmp(mode, "redirect-chain") == 0)
    table = chain_script;
  else if (strcmp(mode, "redirect-cap") == 0)
    table = cap_script;
  else if (strcmp(mode, "redirect-asis") == 0)
    table = asis_script;
  else if (strcmp(mode, "redirect-unrepresentable") == 0)
    table = unrepresentable_script;
  else if (strcmp(mode, "redirect-control") == 0)
    return &control_response;
  else
    return NULL;
  for (size_t index = 0; table[index].path != NULL; index++) {
    if (strcmp(table[index].path, path) == 0)
      return &table[index];
  }
  return NULL;
}

static int new_mode_two_listener(const char *mode) {
  return strcmp(mode, "redirect-cross-authority") == 0 ||
         strcmp(mode, "redirect-origin-rules") == 0;
}

static int new_mode_known(const char *mode) {
  return new_mode_two_listener(mode) ||
         strcmp(mode, "redirect-scheme-unsupported") == 0;
}

static int select_new_response(const char *mode, int listener_index, const char *path,
                               unsigned port1, unsigned port2, ScriptedResponse *out,
                               char *location, size_t location_capacity) {
  memset(out, 0, sizeof *out);
  out->location = NULL;
  if (strcmp(mode, "redirect-cross-authority") == 0) {
    if (listener_index == 0 && strcmp(path, "/cross") == 0) {
      snprintf(location, location_capacity, "http://dest.test:%u/final", port2);
      out->path = "/cross";
      out->status = 302;
      out->location = location;
      out->body = "cross";
      return 0;
    }
    if (listener_index == 1 && strcmp(path, "/final") == 0) {
      out->path = "/final";
      out->status = 200;
      out->body = "cross-final";
      return 0;
    }
    return -1;
  }
  if (strcmp(mode, "redirect-origin-rules") == 0) {
    if (listener_index == 0) {
      if (strcmp(path, "/same") == 0) {
        snprintf(location, location_capacity, "HTTP://LOCALHOST:%u/next-same", port1);
        out->path = "/same";
        out->status = 302;
        out->location = location;
        out->body = "same";
        return 0;
      }
      if (strcmp(path, "/next-same") == 0) {
        out->path = "/next-same";
        out->status = 200;
        out->body = "same-final";
        return 0;
      }
      if (strcmp(path, "/port") == 0) {
        snprintf(location, location_capacity, "http://localhost:%u/next-port", port2);
        out->path = "/port";
        out->status = 302;
        out->location = location;
        out->body = "port";
        return 0;
      }
    } else if (listener_index == 1 && strcmp(path, "/next-port") == 0) {
      out->path = "/next-port";
      out->status = 200;
      out->body = "port-final";
      return 0;
    }
    return -1;
  }
  if (strcmp(mode, "redirect-scheme-unsupported") == 0) {
    if (listener_index == 0 && strcmp(path, "/secure") == 0) {
      out->path = "/secure";
      out->status = 302;
      out->location = "https://dest.test/final";
      out->body = "secure";
      return 0;
    }
    return -1;
  }
  return -1;
}

typedef struct {
  int fd;
  size_t ordinal;
  int listener_index;
  const char *mode;
  unsigned port1;
  unsigned port2;
  int preface_done;
  int hello_done;
  unsigned char buffer[8192];
  size_t used;
  char paths[64][256];
  size_t path_count;
} NewConnection;

#define MAX_NEW_CONNECTIONS 16

static void new_connection_print_done(const NewConnection *connection) {
  printf("DONE %zu %zu %zu", connection->ordinal, accepted_total, connection->path_count);
  for (size_t index = 0; index < connection->path_count; index++)
    printf(" %s", connection->paths[index]);
  printf("\n");
  fflush(stdout);
}

/* Handler for one new-mode connection: append received bytes, consume the client preface and
 * complete frames, and send each scripted response. Returns 0 to keep the connection, 1 when the
 * peer ended it, and -1 on a malformed stream. */
static int new_connection_drain(NewConnection *connection) {
  int peer_closed = 0;
  for (;;) {
    unsigned char chunk[4096];
    ssize_t received = recv(connection->fd, chunk, sizeof chunk, MSG_DONTWAIT);
    if (received > 0) {
      if (connection->used + (size_t)received > sizeof connection->buffer)
        return -1;
      memcpy(connection->buffer + connection->used, chunk, (size_t)received);
      connection->used += (size_t)received;
      continue;
    }
    if (received == 0) {
      peer_closed = 1;
      break;
    }
    if (errno == EINTR)
      continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK)
      break;
    return -1;
  }
  if (!connection->preface_done) {
    if (connection->used < 24)
      return peer_closed ? 1 : 0;
    memmove(connection->buffer, connection->buffer + 24, connection->used - 24);
    connection->used -= 24;
    connection->preface_done = 1;
  }
  size_t offset = 0;
  while (connection->used - offset >= 9) {
    const unsigned char *header = connection->buffer + offset;
    size_t length = frame_length(header);
    if (connection->used - offset < 9 + length)
      break;
    const unsigned char *payload = header + 9;
    if (!connection->hello_done) {
      if (header[3] != FRAME_SETTINGS)
        return -1;
      if (send_server_settings(connection->fd) != 0)
        return -1;
      connection->hello_done = 1;
    } else if (header[3] == FRAME_HEADERS) {
      char request_path[256];
      if (decode_path(payload, length, request_path, sizeof request_path) == 0) {
        if (connection->path_count < 64) {
          snprintf(connection->paths[connection->path_count],
                   sizeof connection->paths[connection->path_count], "%s", request_path);
          connection->path_count++;
        }
        ScriptedResponse response;
        char location[160];
        if (select_new_response(connection->mode, connection->listener_index, request_path,
                                connection->port1, connection->port2, &response, location,
                                sizeof location) == 0)
          (void)send_response(connection->fd, frame_stream_id(header), &response);
      }
    }
    offset += 9 + length;
  }
  if (offset > 0) {
    memmove(connection->buffer, connection->buffer + offset, connection->used - offset);
    connection->used -= offset;
  }
  return peer_closed ? 1 : 0;
}

static int bind_new_listener(int *fd_out, unsigned *port_out) {
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0)
    return -1;
  int reuse = 1;
  (void)setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0 ||
      listen(listener, 16) != 0) {
    close(listener);
    return -1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    close(listener);
    return -1;
  }
  *fd_out = listener;
  *port_out = (unsigned)ntohs(address.sin_port);
  return 0;
}

static int run_new_server(const char *mode) {
  int two_listeners = new_mode_two_listener(mode);
  int listener_count = two_listeners ? 2 : 1;
  int listeners[2] = {-1, -1};
  unsigned ports[2] = {0, 0};
  for (int index = 0; index < listener_count; index++) {
    if (bind_new_listener(&listeners[index], &ports[index]) != 0) {
      perror("redirect-peer: bind");
      for (int prior = 0; prior < index; prior++)
        close(listeners[prior]);
      return 1;
    }
  }
  if (two_listeners)
    printf("PORT %u %u\n", ports[0], ports[1]);
  else
    printf("PORT %u\n", ports[0]);
  fflush(stdout);

  NewConnection connections[MAX_NEW_CONNECTIONS];
  memset(connections, 0, sizeof connections);
  for (int index = 0; index < MAX_NEW_CONNECTIONS; index++)
    connections[index].fd = -1;

  for (;;) {
    struct pollfd poll_fds[2 + MAX_NEW_CONNECTIONS];
    int poll_map[2 + MAX_NEW_CONNECTIONS];
    int poll_count = 0;
    for (int index = 0; index < listener_count; index++) {
      poll_fds[poll_count].fd = listeners[index];
      poll_fds[poll_count].events = POLLIN;
      poll_fds[poll_count].revents = 0;
      poll_map[poll_count] = -(index + 1);
      poll_count++;
    }
    for (int index = 0; index < MAX_NEW_CONNECTIONS; index++) {
      if (connections[index].fd < 0)
        continue;
      poll_fds[poll_count].fd = connections[index].fd;
      poll_fds[poll_count].events = POLLIN;
      poll_fds[poll_count].revents = 0;
      poll_map[poll_count] = index;
      poll_count++;
    }
    int ready = poll(poll_fds, (nfds_t)poll_count, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      perror("redirect-peer: poll");
      return 1;
    }
    /* Existing connections are drained before a new connection is accepted, so a connection the
     * client closed before making its next connection reports its DONE line first, while a
     * connection the client still holds open leaves the new ACCEPT line ahead of its DONE. */
    for (int index = 0; index < poll_count; index++) {
      int connection_index = poll_map[index];
      if (connection_index < 0 || poll_fds[index].revents == 0)
        continue;
      NewConnection *connection = &connections[connection_index];
      int status = new_connection_drain(connection);
      if (status != 0) {
        new_connection_print_done(connection);
        close(connection->fd);
        connection->fd = -1;
      }
    }
    for (int index = 0; index < poll_count; index++) {
      int listener_index = poll_map[index];
      if (listener_index >= 0 || (poll_fds[index].revents & POLLIN) == 0)
        continue;
      int slot = -1;
      for (int candidate = 0; candidate < MAX_NEW_CONNECTIONS; candidate++) {
        if (connections[candidate].fd < 0) {
          slot = candidate;
          break;
        }
      }
      int client = accept(listeners[-listener_index - 1], NULL, NULL);
      if (client < 0) {
        if (errno == EINTR)
          continue;
        perror("redirect-peer: accept");
        continue;
      }
      if (slot < 0) {
        close(client);
        continue;
      }
      accepted_total++;
      printf("ACCEPT %zu\n", accepted_total);
      fflush(stdout);
      NewConnection *connection = &connections[slot];
      memset(connection, 0, sizeof *connection);
      connection->fd = client;
      connection->ordinal = accepted_total;
      connection->listener_index = -listener_index - 1;
      connection->mode = mode;
      connection->port1 = ports[0];
      connection->port2 = ports[1];
    }
  }
}

static void *handle_connection(void *raw) {
  ConnectionArgs *args = (ConnectionArgs *)raw;
  char paths[64][256];
  size_t path_count = 0;
  if (read_client_hello(args->fd) == 0 && send_server_settings(args->fd) == 0) {
    for (;;) {
      unsigned char header[9];
      unsigned char *payload = NULL;
      if (read_frame(args->fd, header, &payload) != 0)
        break;
      if (header[3] == FRAME_HEADERS) {
        char request_path[256];
        if (decode_path(payload, frame_length(header), request_path,
                        sizeof request_path) == 0) {
          if (path_count < 64) {
            snprintf(paths[path_count], sizeof paths[path_count], "%s", request_path);
            path_count++;
          }
          const ScriptedResponse *response =
            select_response(args->mode, request_path);
          if (response != NULL)
            (void)send_response(args->fd, frame_stream_id(header), response);
        }
      }
      free(payload);
    }
  }
  pthread_mutex_lock(&record_lock);
  printf("DONE %zu %zu %zu", args->ordinal, accepted_total, path_count);
  for (size_t index = 0; index < path_count; index++)
    printf(" %s", paths[index]);
  printf("\n");
  fflush(stdout);
  pthread_mutex_unlock(&record_lock);
  close(args->fd);
  free(args);
  return NULL;
}

static int known_mode(const char *mode) {
  return strcmp(mode, "redirect-chain") == 0 ||
         strcmp(mode, "redirect-cap") == 0 ||
         strcmp(mode, "redirect-asis") == 0 ||
         strcmp(mode, "redirect-unrepresentable") == 0 ||
         strcmp(mode, "redirect-control") == 0;
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <redirect-chain|redirect-cap|redirect-asis|"
                    "redirect-unrepresentable|redirect-control|redirect-cross-authority|"
                    "redirect-origin-rules|redirect-scheme-unsupported>\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);
  if (new_mode_known(argv[1]))
    return run_new_server(argv[1]);
  if (!known_mode(argv[1])) {
    fprintf(stderr, "usage: %s <redirect-chain|redirect-cap|redirect-asis|"
                    "redirect-unrepresentable|redirect-control|redirect-cross-authority|"
                    "redirect-origin-rules|redirect-scheme-unsupported>\n", argv[0]);
    return 2;
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("redirect-peer: socket");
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
    perror("redirect-peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 16) != 0) {
    perror("redirect-peer: listen");
    close(listener);
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("redirect-peer: getsockname");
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
      perror("redirect-peer: accept");
      close(listener);
      return 1;
    }
    size_t ordinal;
    pthread_mutex_lock(&record_lock);
    accepted_total++;
    ordinal = accepted_total;
    pthread_mutex_unlock(&record_lock);
    ConnectionArgs *args = malloc(sizeof *args);
    if (args == NULL) {
      close(client);
      continue;
    }
    args->fd = client;
    args->ordinal = ordinal;
    args->mode = argv[1];
    pthread_t thread;
    if (pthread_create(&thread, NULL, handle_connection, args) != 0) {
      perror("redirect-peer: pthread_create");
      close(client);
      free(args);
      continue;
    }
    pthread_detach(thread);
  }
}
