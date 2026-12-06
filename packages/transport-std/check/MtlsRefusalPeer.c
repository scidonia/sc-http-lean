/*
  A local TLS peer for the readable-alert and reset controls.

  Modes, each serving one loopback connection:

    delivered-alert  negotiate TLS 1.3 only and require a client certificate issued by `--ca`.
                     A client that presents none is refused by OpenSSL with the TLS 1.3
                     `certificate_required` alert. The peer keeps the TCP connection open after
                     that alert and reads and discards the client's ciphertext, so the alert stays
                     readable and no reset can race the client's request write.
    reset-during-write
                     complete a TLS 1.3 handshake without requesting a client certificate, wait
                     for readable request ciphertext, require at least one positive byte, then
                     abort the connection with `SO_LINGER` zero. The client observes a reset during
                     request writing with no readable TLS alert, so public `exchange` reports its
                     existing call-boundary send failure. This control does not demonstrate that a
                     `certificate_required` identity alert was emitted and then lost. If no request
                     byte arrives, the peer exits nonzero without the abortive reset, so a run that
                     never reached the request write is not reported as a passing control.

  Arguments:
    --port <n>    port to bind, 0 for an ephemeral one
    --cert <path> PEM server certificate chain
    --key <path>  PEM server private key
    --ca <path>   PEM authority that signs the required client certificate (delivered-alert only)
    --mode <mode> delivered-alert (default) or reset-during-write

  The peer binds 127.0.0.1 only, prints `peer: listening 127.0.0.1:<port>`, and uses no public
  network. Diagnostics go to standard error.
*/

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define PEER_ACCEPT_TIMEOUT_MS 15000
#define PEER_SOCKET_TIMEOUT_SECONDS 15

typedef struct {
  int port;
  const char *cert;
  const char *key;
  const char *ca;
  const char *mode;
} peer_options;

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

static int parse_options(int argc, char **argv, peer_options *options) {
  memset(options, 0, sizeof *options);
  options->mode = "delivered-alert";
  for (int i = 1; i < argc; i++) {
    const char *flag = argv[i];
    if (i + 1 >= argc) {
      fprintf(stderr, "peer: %s needs a value\n", flag);
      return 0;
    }
    const char *value = argv[++i];
    if (strcmp(flag, "--port") == 0) {
      char *end = NULL;
      long parsed = strtol(value, &end, 10);
      if (end == NULL || *end != '\0' || parsed < 0 || parsed > 65535) {
        fprintf(stderr, "peer: invalid port %s\n", value);
        return 0;
      }
      options->port = (int)parsed;
    } else if (strcmp(flag, "--cert") == 0) {
      options->cert = value;
    } else if (strcmp(flag, "--key") == 0) {
      options->key = value;
    } else if (strcmp(flag, "--ca") == 0) {
      options->ca = value;
    } else if (strcmp(flag, "--mode") == 0) {
      if (strcmp(value, "delivered-alert") != 0 && strcmp(value, "reset-during-write") != 0) {
        fprintf(stderr, "peer: unknown mode %s\n", value);
        return 0;
      }
      options->mode = value;
    } else {
      fprintf(stderr, "peer: unknown argument %s\n", flag);
      return 0;
    }
  }
  if (options->cert == NULL || options->key == NULL) {
    fprintf(stderr, "peer: --cert and --key are required\n");
    return 0;
  }
  if (strcmp(options->mode, "delivered-alert") == 0 && options->ca == NULL) {
    fprintf(stderr, "peer: delivered-alert requires --ca\n");
    return 0;
  }
  return 1;
}

static void set_socket_timeout(int fd) {
  struct timeval timeout;
  timeout.tv_sec = PEER_SOCKET_TIMEOUT_SECONDS;
  timeout.tv_usec = 0;
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout);
}

/* Keep the connection open and consume the client's ciphertext so its request write can complete.
   The fatal alert has already been written to the socket by the failed handshake; reading the
   other direction never consumes it. Returns after the client closes or the receive timeout. */
static void hold_open(int connection) {
  unsigned char discard[16384];
  for (;;) {
    ssize_t received = recv(connection, discard, sizeof discard, 0);
    if (received > 0) {
      continue;
    }
    if (received == 0) {
      return;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return;
    }
    return;
  }
}

/* Wait until at least one byte of the client's request ciphertext has been read, then abort the
   connection so the client's in-flight request write observes a reset rather than a readable TLS
   alert. Returns 0 only after that abortive close. A poll or read that fails, a connection that
   ends, or a bound that expires before any request byte arrives closes the connection without the
   abortive reset and returns nonzero, so the scenario fails instead of passing on a reset it did
   not earn. */
static int reset_during_request_write(int connection) {
  int requestBytes = 0;
  while (requestBytes == 0) {
    struct pollfd ready = {.fd = connection, .events = POLLIN, .revents = 0};
    int polled = poll(&ready, 1, PEER_ACCEPT_TIMEOUT_MS);
    if (polled < 0) {
      if (errno == EINTR) {
        continue;
      }
      fprintf(stderr, "peer: poll before the reset failed: %s\n", strerror(errno));
      close(connection);
      return 7;
    }
    if (polled == 0) {
      fprintf(stderr, "peer: the request write did not start before the reset bound\n");
      close(connection);
      return 7;
    }
    if ((ready.revents & POLLIN) == 0) {
      fprintf(stderr, "peer: the connection became ready (%d) without request ciphertext\n",
              ready.revents);
      close(connection);
      return 7;
    }
    unsigned char first[4096];
    ssize_t received = recv(connection, first, sizeof first, 0);
    if (received > 0) {
      requestBytes = 1;
    } else if (received == 0) {
      fprintf(stderr, "peer: the client closed before any request ciphertext arrived\n");
      close(connection);
      return 7;
    } else if (errno == EINTR) {
      continue;
    } else {
      fprintf(stderr, "peer: receive before the reset failed: %s\n", strerror(errno));
      close(connection);
      return 7;
    }
  }
  struct linger abortive = {.l_onoff = 1, .l_linger = 0};
  if (setsockopt(connection, SOL_SOCKET, SO_LINGER, &abortive, sizeof abortive) != 0) {
    fprintf(stderr, "peer: linger failed: %s\n", strerror(errno));
    close(connection);
    return 7;
  }
  close(connection);
  return 0;
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);
  peer_options options;
  if (!parse_options(argc, argv, &options)) {
    return 2;
  }
  setvbuf(stdout, NULL, _IOLBF, 0);

  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    fprintf(stderr, "peer: socket failed: %s\n", strerror(errno));
    return 3;
  }
  int reuse = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);

  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_port = htons((uint16_t)options.port);
  if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1) {
    fprintf(stderr, "peer: could not encode the loopback address\n");
    close(listen_fd);
    return 3;
  }
  if (bind(listen_fd, (struct sockaddr *)&address, sizeof address) != 0) {
    fprintf(stderr, "peer: bind failed: %s\n", strerror(errno));
    close(listen_fd);
    return 3;
  }
  socklen_t address_length = sizeof address;
  if (getsockname(listen_fd, (struct sockaddr *)&address, &address_length) != 0) {
    fprintf(stderr, "peer: getsockname failed: %s\n", strerror(errno));
    close(listen_fd);
    return 3;
  }
  char host[INET_ADDRSTRLEN];
  if (inet_ntop(AF_INET, &address.sin_addr, host, sizeof host) == NULL ||
      strcmp(host, "127.0.0.1") != 0) {
    fprintf(stderr, "peer: did not bind loopback\n");
    close(listen_fd);
    return 3;
  }
  if (listen(listen_fd, 1) != 0) {
    fprintf(stderr, "peer: listen failed: %s\n", strerror(errno));
    close(listen_fd);
    return 3;
  }
  printf("peer: listening %s:%u\n", host, (unsigned)ntohs(address.sin_port));
  fflush(stdout);

  struct pollfd ready = {.fd = listen_fd, .events = POLLIN, .revents = 0};
  int polled = poll(&ready, 1, PEER_ACCEPT_TIMEOUT_MS);
  if (polled <= 0) {
    fprintf(stderr, "peer: no client connected\n");
    close(listen_fd);
    return 0;
  }
  int connection = accept(listen_fd, NULL, NULL);
  close(listen_fd);
  if (connection < 0) {
    fprintf(stderr, "peer: accept failed: %s\n", strerror(errno));
    return 3;
  }
  set_socket_timeout(connection);

  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL) {
    report_openssl("context");
    close(connection);
    return 4;
  }
  SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_set_min_proto_version(context, TLS1_3_VERSION) != 1 ||
      SSL_CTX_set_max_proto_version(context, TLS1_3_VERSION) != 1) {
    report_openssl("TLS 1.3 bounds");
    SSL_CTX_free(context);
    close(connection);
    return 4;
  }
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
  if (strcmp(options.mode, "delivered-alert") == 0) {
    if (SSL_CTX_load_verify_locations(context, options.ca, NULL) != 1) {
      report_openssl("client certificate authority");
      SSL_CTX_free(context);
      close(connection);
      return 4;
    }
    SSL_CTX_set_verify(context, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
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
  if (strcmp(options.mode, "reset-during-write") == 0) {
    if (accepted != 1) {
      int error = SSL_get_error(ssl, accepted);
      fprintf(stderr, "peer: the reset-during-write handshake did not complete (SSL error %d)\n",
              error);
      ERR_clear_error();
      SSL_free(ssl);
      SSL_CTX_free(context);
      close(connection);
      return 6;
    }
    /* The handshake is complete; wait for the request ciphertext, then reset with no alert. The
       peer exits nonzero if the request write never started, so the scenario cannot pass on a
       reset the control did not earn. */
    SSL_free(ssl);
    SSL_CTX_free(context);
    return reset_during_request_write(connection);
  }

  if (accepted == 1) {
    /* The strict mode expected a client with no identity. Serving it would not be this control. */
    fprintf(stderr, "peer: the client presented a certificate the strict mode accepted\n");
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(connection);
    return 5;
  }
  int error = SSL_get_error(ssl, accepted);
  unsigned long reason = ERR_peek_error();
  fprintf(stderr, "peer: strict handshake refused (SSL error %d, reason %d)\n",
          error, (int)(reason == 0 ? 0 : ERR_GET_REASON(reason)));
  ERR_clear_error();
  /* The failed handshake has written the fatal alert to the socket. Keep the session and the
     connection open so the alert stays readable; discard the client's request ciphertext. */
  hold_open(connection);
  SSL_free(ssl);
  SSL_CTX_free(context);
  return 0;
}
