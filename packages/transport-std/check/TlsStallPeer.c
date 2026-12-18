/*
 * A deterministic TLS no-read peer for transport-std's runtime checks.
 *
 * It binds 127.0.0.1 on an ephemeral port, prints `PORT <n>`, accepts one connection, completes
 * `SSL_accept`, and prints `READY`. It then polls standard input and the connection without
 * calling `SSL_read`: the first readable event on the connection prints `DATA`, which shows that
 * application ciphertext crossed the verified session while the peer was not reading. The peer
 * reads nothing until standard input carries a `RELEASE` line. After `RELEASE` it drains with
 * `SSL_read` and requires the client's `close_notify`: anything other than a zero read with
 * `SSL_ERROR_ZERO_RETURN` and `SSL_RECEIVED_SHUTDOWN` set reports the failure and exits 6. A
 * clean client alert exits 0 without a reciprocal server `SSL_shutdown`, because the client has
 * already closed its side in both the explicit-close control and the released stall target (whose
 * deadline error close sends `close_notify` on the at-rest session), and the detector observes
 * only the client's alert. Before either drain exit it prints `RESULT read=<n> ssl_error=<n>
 * received_shutdown=<0|1>` from the same `SSL_get_error`/`SSL_get_shutdown` detector, so a driver
 * can name the tuple it observed instead of inferring it from the exit status alone; only the
 * clean tuple exits 0.
 *
 * The no-read phase alone keeps a large request write from completing in the caller's native send
 * path: the client fills its socket buffers and then waits. No receive-buffer throttle is applied,
 * because a deliberately tiny `SO_RCVBUF` only slowed the post-release drain inside the test
 * (~508 KiB in 12 s with a 4 KiB window) without changing the stall. Only loopback is used and no
 * external tool is invoked.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define ACCEPT_TIMEOUT_MS 15000
#define PHASE_TIMEOUT_MS 15000

typedef struct {
  int port;
  const char *cert;
  const char *key;
} peer_options;

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "stall-peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "stall-peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

static int parse_options(int argc, char **argv, peer_options *options) {
  memset(options, 0, sizeof *options);

  for (int i = 1; i < argc; i++) {
    const char *flag = argv[i];
    if (i + 1 >= argc) {
      fprintf(stderr, "stall-peer: %s needs a value\n", flag);
      return 0;
    }
    const char *value = argv[++i];
    if (strcmp(flag, "--port") == 0) {
      char *end = NULL;
      long parsed = strtol(value, &end, 10);
      if (end == NULL || *end != '\0' || parsed < 0 || parsed > 65535) {
        fprintf(stderr, "stall-peer: invalid port %s\n", value);
        return 0;
      }
      options->port = (int)parsed;
    } else if (strcmp(flag, "--cert") == 0) {
      options->cert = value;
    } else if (strcmp(flag, "--key") == 0) {
      options->key = value;
    } else {
      fprintf(stderr, "stall-peer: unknown argument %s\n", flag);
      return 0;
    }
  }

  if (options->cert == NULL || options->key == NULL) {
    fprintf(stderr, "stall-peer: --cert and --key are required\n");
    return 0;
  }
  return 1;
}

static int listen_on_loopback(int port) {
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    fprintf(stderr, "stall-peer: socket failed: %s\n", strerror(errno));
    return -1;
  }
  int reuse = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);

  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_port = htons((uint16_t)port);
  if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1) {
    fprintf(stderr, "stall-peer: could not encode the loopback address\n");
    close(listener);
    return -1;
  }
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    fprintf(stderr, "stall-peer: bind failed: %s\n", strerror(errno));
    close(listener);
    return -1;
  }
  if (listen(listener, 1) != 0) {
    fprintf(stderr, "stall-peer: listen failed: %s\n", strerror(errno));
    close(listener);
    return -1;
  }
  return listener;
}

static int report_port(int listener) {
  struct sockaddr_in address;
  socklen_t length = sizeof address;
  if (getsockname(listener, (struct sockaddr *)&address, &length) != 0) {
    fprintf(stderr, "stall-peer: getsockname failed: %s\n", strerror(errno));
    return 0;
  }
  printf("PORT %u\n", (unsigned)ntohs(address.sin_port));
  fflush(stdout);
  return 1;
}

/* Wait until the driver writes RELEASE. The connection is polled only for readability, and the
   readable bytes are never consumed here: the peer is deliberately not reading its TLS stream. */
static int wait_for_release(int connection) {
  int data_reported = 0;
  for (;;) {
    struct pollfd descriptors[2];
    descriptors[0].fd = 0;
    descriptors[0].events = POLLIN;
    descriptors[0].revents = 0;
    descriptors[1].fd = connection;
    descriptors[1].events = data_reported ? 0 : POLLIN;
    descriptors[1].revents = 0;
    nfds_t count = data_reported ? 1 : 2;

    int polled = poll(descriptors, count, PHASE_TIMEOUT_MS);
    if (polled < 0) {
      if (errno == EINTR) {
        continue;
      }
      fprintf(stderr, "stall-peer: poll failed: %s\n", strerror(errno));
      return 0;
    }
    if (polled == 0) {
      fprintf(stderr, "stall-peer: timed out waiting for RELEASE\n");
      return 0;
    }
    if (!data_reported && (descriptors[1].revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
      printf("DATA\n");
      fflush(stdout);
      data_reported = 1;
    }
    if ((descriptors[0].revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
      char line[64];
      if (fgets(line, sizeof line, stdin) == NULL) {
        return 0;
      }
      if (strncmp(line, "RELEASE", 7) == 0) {
        return 1;
      }
    }
  }
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);
  setvbuf(stdout, NULL, _IOLBF, 0);

  peer_options options;
  if (!parse_options(argc, argv, &options)) {
    return 2;
  }

  int listener = listen_on_loopback(options.port);
  if (listener < 0) {
    return 3;
  }
  if (!report_port(listener)) {
    close(listener);
    return 3;
  }

  struct pollfd ready = {.fd = listener, .events = POLLIN, .revents = 0};
  int polled = poll(&ready, 1, ACCEPT_TIMEOUT_MS);
  if (polled <= 0) {
    fprintf(stderr, "stall-peer: no client connected\n");
    close(listener);
    return 0;
  }
  int connection = accept(listener, NULL, NULL);
  close(listener);
  if (connection < 0) {
    fprintf(stderr, "stall-peer: accept failed: %s\n", strerror(errno));
    return 3;
  }

  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL) {
    report_openssl("context");
    close(connection);
    return 4;
  }
  SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_use_certificate_chain_file(context, options.cert) != 1) {
    report_openssl("certificate");
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }
  if (SSL_CTX_use_PrivateKey_file(context, options.key, SSL_FILETYPE_PEM) != 1) {
    report_openssl("private key");
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }
  if (SSL_CTX_check_private_key(context) != 1) {
    report_openssl("private key check");
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }

  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    report_openssl("session");
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }
  if (SSL_set_fd(ssl, connection) != 1) {
    report_openssl("set fd");
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }

  int accepted = SSL_accept(ssl);
  if (accepted != 1) {
    report_openssl("handshake");
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }

  printf("READY\n");
  fflush(stdout);

  if (!wait_for_release(connection)) {
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(connection);
    return 5;
  }

  unsigned char buffer[16384];
  int count;
  while ((count = SSL_read(ssl, buffer, (int)sizeof buffer)) > 0) {
  }

  /* Only the client's close_notify is a clean end. `SSL_ERROR_ZERO_RETURN` with a zero read is
   * the alert's result; a syscall or SSL error, a bare TCP EOF without the alert, or any other
   * termination must fail this peer rather than pass as a clean shutdown. */
  int read_error = SSL_get_error(ssl, count);
  int received_shutdown = (SSL_get_shutdown(ssl) & SSL_RECEIVED_SHUTDOWN) != 0;
  printf("RESULT read=%d ssl_error=%d received_shutdown=%d\n", count, read_error,
         received_shutdown);
  fflush(stdout);
  if (count != 0 || read_error != SSL_ERROR_ZERO_RETURN || !received_shutdown) {
    fprintf(stderr,
            "stall-peer: expected the client's close_notify, got read=%d ssl_error=%d "
            "received_shutdown=%d\n",
            count, read_error, received_shutdown);
    unsigned long detail = ERR_get_error();
    if (detail != 0) {
      char text[256];
      ERR_error_string_n(detail, text, sizeof text);
      fprintf(stderr, "stall-peer: drain error: %s\n", text);
    }
    ERR_clear_error();
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(connection);
    return 6;
  }
  /* A clean client close_notify is the whole observation, so this peer exits 0 on it. It does
   * not answer with its own close_notify: the client has already closed its side in both the
   * explicit-close control and the released stall target, so that reply write can fail with
   * EPIPE and is not part of what the detector reports. A failed drain still returned 6 above. */
  ERR_clear_error();

  SSL_free(ssl);
  SSL_CTX_free(context);
  close(connection);
  return 0;
}
