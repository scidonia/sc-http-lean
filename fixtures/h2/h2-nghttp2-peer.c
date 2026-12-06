/*
 * The independent loopback HTTP/2 fixture peer for the multi-stream framing case.
 *
 * Usage: h2-nghttp2-peer multi-stream
 *
 * This peer is separate from `h2-peer.c`: it does no HTTP/2 framing itself. It hands the
 * connection preface, SETTINGS and every request to libnghttp2 and emits the frames the library
 * produces, so the response the caller observes is framed by an implementation the client did
 * not write. It binds only 127.0.0.1 on an ephemeral port and prints `PORT <n>`.
 *
 * The peer serves one accepted connection. It answers each client-initiated request stream with
 * its own response: stream 1 gets status 200 with body `first`, and stream 3 gets status 201 with
 * body `second`. Any other stream identifier is a fixture error and fails the peer. It exits 0
 * after both responses have been sent and their streams closed, and it never reads a public
 * network interface.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <nghttp2/nghttp2.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

enum { EXPECTED_STREAMS = 2 };

struct response_body {
  const char *data;
  size_t length;
  size_t offset;
};

struct server_state {
  struct response_body first;
  struct response_body second;
  int submitted;
  int closed;
};

static int write_all(int fd, const uint8_t *data, size_t length) {
  while (length > 0) {
    ssize_t sent = send(fd, data, length, 0);
    if (sent < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    if (sent == 0)
      return -1;
    data += (size_t)sent;
    length -= (size_t)sent;
  }
  return 0;
}

static nghttp2_ssize body_read_callback(nghttp2_session *session, int32_t stream_id,
                                        uint8_t *buf, size_t length, uint32_t *data_flags,
                                        nghttp2_data_source *source, void *user_data) {
  (void)session;
  (void)stream_id;
  (void)user_data;
  struct response_body *body = (struct response_body *)source->ptr;
  size_t remaining = body->length - body->offset;
  if (remaining > length)
    remaining = length;
  memcpy(buf, body->data + body->offset, remaining);
  body->offset += remaining;
  if (body->offset == body->length)
    *data_flags |= NGHTTP2_DATA_FLAG_EOF;
  return (nghttp2_ssize)remaining;
}

static int submit_response(nghttp2_session *session, int32_t stream_id,
                           struct response_body *body, const char *status) {
  nghttp2_nv header = {
    .name = (uint8_t *)":status",
    .value = (uint8_t *)status,
    .namelen = 7,
    .valuelen = strlen(status),
    .flags = NGHTTP2_NV_FLAG_NONE
  };
  nghttp2_data_provider2 provider = {
    .source = { .ptr = body },
    .read_callback = body_read_callback
  };
  int result = nghttp2_submit_response2(session, stream_id, &header, 1, &provider);
  if (result != 0) {
    fprintf(stderr, "h2-nghttp2-peer: submit_response for stream %d failed: %s\n",
            stream_id, nghttp2_strerror(result));
    return -1;
  }
  return 0;
}

static int on_frame_recv(nghttp2_session *session, const nghttp2_frame *frame,
                         void *user_data) {
  struct server_state *state = (struct server_state *)user_data;
  if (frame->hd.type != NGHTTP2_HEADERS)
    return 0;
  if (frame->headers.cat != NGHTTP2_HCAT_REQUEST)
    return 0;
  if ((frame->hd.flags & NGHTTP2_FLAG_END_STREAM) == 0)
    return 0;
  if (frame->hd.stream_id == 1) {
    state->first.data = "first";
    state->first.length = 5;
    state->first.offset = 0;
    if (submit_response(session, frame->hd.stream_id, &state->first, "200") != 0)
      return NGHTTP2_ERR_CALLBACK_FAILURE;
  } else if (frame->hd.stream_id == 3) {
    state->second.data = "second";
    state->second.length = 6;
    state->second.offset = 0;
    if (submit_response(session, frame->hd.stream_id, &state->second, "201") != 0)
      return NGHTTP2_ERR_CALLBACK_FAILURE;
  } else {
    fprintf(stderr, "h2-nghttp2-peer: unexpected request stream %d\n",
            frame->hd.stream_id);
    return NGHTTP2_ERR_CALLBACK_FAILURE;
  }
  state->submitted++;
  return 0;
}

static int on_stream_close(nghttp2_session *session, int32_t stream_id,
                           uint32_t error_code, void *user_data) {
  (void)session;
  (void)stream_id;
  (void)error_code;
  struct server_state *state = (struct server_state *)user_data;
  state->closed++;
  return 0;
}

/* Keep the connection readable after both responses are sent, so the client's own control
 * writes (for example the receive-window updates its reader returns for response DATA) are
 * accepted rather than hitting a closed socket. Exits when the client closes or errors. */
static void drain_client(int fd) {
  uint8_t buffer[16384];
  for (;;) {
    ssize_t received = recv(fd, buffer, sizeof buffer, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      return;
    }
    if (received == 0)
      return;
  }
}

static int flush_session(int fd, nghttp2_session *session) {
  for (;;) {
    const uint8_t *data = NULL;
    ssize_t length = nghttp2_session_mem_send(session, &data);
    if (length < 0) {
      fprintf(stderr, "h2-nghttp2-peer: mem_send failed: %s\n",
              nghttp2_strerror((int)length));
      return -1;
    }
    if (length == 0)
      return 0;
    if (write_all(fd, data, (size_t)length) != 0) {
      perror("h2-nghttp2-peer: send");
      return -1;
    }
  }
}

int main(int argc, char **argv) {
  if (argc != 2 || strcmp(argv[1], "multi-stream") != 0) {
    fprintf(stderr, "usage: %s multi-stream\n", argv[0]);
    return 2;
  }
  signal(SIGPIPE, SIG_IGN);

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("h2-nghttp2-peer: socket");
    return 1;
  }
  int reuse = 1;
  if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) != 0) {
    perror("h2-nghttp2-peer: setsockopt");
    return 1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("h2-nghttp2-peer: bind");
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("h2-nghttp2-peer: listen");
    return 1;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &address_length) != 0) {
    perror("h2-nghttp2-peer: getsockname");
    return 1;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  if (client < 0) {
    perror("h2-nghttp2-peer: accept");
    return 1;
  }
  close(listener);

  struct server_state state;
  memset(&state, 0, sizeof state);
  nghttp2_session_callbacks *callbacks = NULL;
  if (nghttp2_session_callbacks_new(&callbacks) != 0) {
    fprintf(stderr, "h2-nghttp2-peer: callbacks allocation failed\n");
    return 1;
  }
  nghttp2_session_callbacks_set_on_frame_recv_callback(callbacks, on_frame_recv);
  nghttp2_session_callbacks_set_on_stream_close_callback(callbacks, on_stream_close);
  nghttp2_session *session = NULL;
  int result = nghttp2_session_server_new(&session, callbacks, &state);
  nghttp2_session_callbacks_del(callbacks);
  if (result != 0) {
    fprintf(stderr, "h2-nghttp2-peer: server session failed: %s\n",
            nghttp2_strerror(result));
    return 1;
  }
  result = nghttp2_submit_settings(session, NGHTTP2_FLAG_NONE, NULL, 0);
  if (result != 0) {
    fprintf(stderr, "h2-nghttp2-peer: submit_settings failed: %s\n",
            nghttp2_strerror(result));
    return 1;
  }

  int exit_code = 0;
  while (state.closed < EXPECTED_STREAMS) {
    if (flush_session(client, session) != 0) {
      exit_code = 1;
      break;
    }
    if (state.closed >= EXPECTED_STREAMS)
      break;
    uint8_t buffer[16384];
    ssize_t received = recv(client, buffer, sizeof buffer, 0);
    if (received < 0) {
      if (errno == EINTR)
        continue;
      perror("h2-nghttp2-peer: recv");
      exit_code = 1;
      break;
    }
    if (received == 0)
      break;
    ssize_t consumed = nghttp2_session_mem_recv(session, buffer, (size_t)received);
    if (consumed < 0) {
      fprintf(stderr, "h2-nghttp2-peer: mem_recv failed: %s\n",
              nghttp2_strerror((int)consumed));
      exit_code = 1;
      break;
    }
  }
  if (exit_code == 0 && flush_session(client, session) != 0)
    exit_code = 1;
  if (exit_code == 0 && state.submitted != EXPECTED_STREAMS) {
    fprintf(stderr, "h2-nghttp2-peer: served %d of %d request streams\n",
            state.submitted, EXPECTED_STREAMS);
    exit_code = 1;
  }
  if (exit_code == 0 && state.closed != EXPECTED_STREAMS) {
    fprintf(stderr, "h2-nghttp2-peer: closed %d of %d response streams\n",
            state.closed, EXPECTED_STREAMS);
    exit_code = 1;
  }
  if (exit_code == 0)
    drain_client(client);

  nghttp2_session_del(session);
  close(client);
  return exit_code;
}
