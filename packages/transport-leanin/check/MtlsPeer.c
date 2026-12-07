/*
  A strict TLS 1.3 loopback peer for the `TransportLeanin` client-identity checks.

  The peer binds `127.0.0.1` on an ephemeral port, reports the port it bound as `PORT <n>` on
  standard output, reports one `LISTENING` line once the listener is ready to queue a connection,
  accepts one connection, and requires a client certificate issued by the configured authority.
  `PORT` names the socket; `LISTENING` is the explicit readiness barrier the check consumes before
  it lets the caller connect, so the case never races the peer's startup. TLS 1.3 is both the
  minimum and maximum protocol, so a client that presents no identity is refused with the
  `certificate_required` alert the client session reports as `clientIdentityRequired`.

  After a verified handshake the peer prints the RFC 2253 subject of the certificate it actually
  verified as one `SUBJECT <subject>` line, reads the request head, and answers with a
  `Content-Length: 5` response carrying the same five body bytes the package peer's `tls` mode
  serves. A refused handshake sends the TLS 1.3 alert, prints one `ALERT_SENT` line after that
  alert was sent, keeps the transport open and raw-drains it until the client ends, and serves
  nothing.

  Arguments:
    strict --cert <pem> --key <pem> --client-ca <pem>

  Every file is a path the caller generated under its temporary artifact directory. The peer uses
  no public network and no interface other than loopback.
*/

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static const unsigned char fixed_body[] = {0x00, 0x01, 0xFF, 'o', 'k'};

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "strict peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "strict peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

static int parse_options(int argc, char **argv, const char **cert, const char **key,
                         const char **client_ca) {
  *cert = NULL;
  *key = NULL;
  *client_ca = NULL;
  if (argc < 2 || strcmp(argv[1], "strict") != 0) {
    return 0;
  }
  for (int i = 2; i < argc; i++) {
    const char *flag = argv[i];
    if (i + 1 >= argc) {
      fprintf(stderr, "strict peer: %s needs a value\n", flag);
      return 0;
    }
    const char *value = argv[++i];
    if (strcmp(flag, "--cert") == 0) {
      *cert = value;
    } else if (strcmp(flag, "--key") == 0) {
      *key = value;
    } else if (strcmp(flag, "--client-ca") == 0) {
      *client_ca = value;
    } else {
      fprintf(stderr, "strict peer: unknown argument %s\n", flag);
      return 0;
    }
  }
  return *cert != NULL && *key != NULL && *client_ca != NULL;
}

static int send_all(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = data;
  size_t sent = 0;
  while (sent < length) {
    int written = SSL_write(ssl, bytes + sent, (int)(length - sent));
    if (written <= 0) {
      return 0;
    }
    sent += (size_t)written;
  }
  return 1;
}

/* Read the whole request head. A one-request carrier is all any caller sends before the response,
   so stopping at the terminating blank line is enough. */
static int read_request_head(SSL *ssl) {
  char buffer[4096];
  size_t used = 0;
  while (used < sizeof buffer) {
    int received = SSL_read(ssl, buffer + used, (int)(sizeof buffer - used));
    if (received <= 0) {
      return 0;
    }
    used += (size_t)received;
    if (used >= 4 && memcmp(buffer + used - 4, "\r\n\r\n", 4) == 0) {
      return 1;
    }
  }
  return 1;
}

/* Report the subject of the certificate this peer verified, in the same RFC 2253 form
   `openssl x509 -subject -nameopt RFC2253` prints. */
static void report_subject(SSL *ssl) {
  X509 *peer = SSL_get1_peer_certificate(ssl);
  if (peer == NULL) {
    fprintf(stderr, "strict peer: no client certificate was verified\n");
    return;
  }
  X509_NAME *name = X509_get_subject_name(peer);
  BIO *bio = BIO_new(BIO_s_mem());
  if (name == NULL || bio == NULL) {
    report_openssl("client subject");
    BIO_free(bio);
    X509_free(peer);
    return;
  }
  if (X509_NAME_print_ex(bio, name, 0, XN_FLAG_RFC2253) < 0) {
    report_openssl("client subject");
    BIO_free(bio);
    X509_free(peer);
    return;
  }
  char *data = NULL;
  long length = BIO_get_mem_data(bio, &data);
  if (length < 0 || data == NULL) {
    fprintf(stderr, "strict peer: the client subject is unreadable\n");
  } else {
    printf("SUBJECT %.*s\n", (int)length, data);
    fflush(stdout);
  }
  BIO_free(bio);
  X509_free(peer);
}

int main(int argc, char **argv) {
  /* A client that ends its transport while this peer still has a record to write must see a failed
     write, not a SIGPIPE that kills the peer before its own report. */
  signal(SIGPIPE, SIG_IGN);

  const char *cert = NULL;
  const char *key = NULL;
  const char *client_ca = NULL;
  if (!parse_options(argc, argv, &cert, &key, &client_ca)) {
    fprintf(stderr, "usage: %s strict --cert <pem> --key <pem> --client-ca <pem>\n", argv[0]);
    return 2;
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("strict peer: socket");
    return 1;
  }
  int reuse = 1;
  if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) != 0) {
    perror("strict peer: SO_REUSEADDR");
    close(listener);
    return 1;
  }
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("strict peer: bind");
    close(listener);
    return 1;
  }
  if (listen(listener, 1) != 0) {
    perror("strict peer: listen");
    close(listener);
    return 1;
  }
  struct sockaddr_in bound;
  socklen_t bound_length = sizeof bound;
  if (getsockname(listener, (struct sockaddr *)&bound, &bound_length) != 0) {
    perror("strict peer: getsockname");
    close(listener);
    return 1;
  }
  printf("PORT %d\n", (int)ntohs(bound.sin_port));
  fflush(stdout);

  /* The listener is bound and listening; report that explicitly so the check's start signal is the
     peer's ready state rather than the port alone. The peer then blocks in accept until the one
     caller connects. */
  printf("LISTENING\n");
  fflush(stdout);

  int client = accept(listener, NULL, NULL);
  if (client < 0) {
    perror("strict peer: accept");
    close(listener);
    return 1;
  }
  close(listener);

  SSL_CTX *context = SSL_CTX_new(TLS_server_method());
  if (context == NULL) {
    report_openssl("SSL_CTX_new");
    close(client);
    return 1;
  }
  if (SSL_CTX_set_min_proto_version(context, TLS1_3_VERSION) != 1 ||
      SSL_CTX_set_max_proto_version(context, TLS1_3_VERSION) != 1) {
    report_openssl("TLS 1.3 protocol bounds");
    SSL_CTX_free(context);
    close(client);
    return 1;
  }
  SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
  if (SSL_CTX_use_certificate_chain_file(context, cert) != 1 ||
      SSL_CTX_use_PrivateKey_file(context, key, SSL_FILETYPE_PEM) != 1 ||
      SSL_CTX_check_private_key(context) != 1) {
    report_openssl("server credentials");
    SSL_CTX_free(context);
    close(client);
    return 1;
  }
  if (SSL_CTX_load_verify_locations(context, client_ca, NULL) != 1) {
    report_openssl("client certificate authority");
    SSL_CTX_free(context);
    close(client);
    return 1;
  }
  SSL_CTX_set_verify(context, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
  SSL_CTX_set_verify_depth(context, 4);

  SSL *ssl = SSL_new(context);
  if (ssl == NULL) {
    report_openssl("SSL_new");
    SSL_CTX_free(context);
    close(client);
    return 1;
  }
  if (SSL_set_fd(ssl, client) != 1) {
    report_openssl("SSL_set_fd");
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(client);
    return 1;
  }
  if (SSL_accept(ssl) != 1) {
    /* A client that presents no identity is refused here, and OpenSSL sends the TLS 1.3
       certificate_required alert the client session reports as clientIdentityRequired. The alert
       is readable, but a client that is still writing its request can otherwise race this peer's
       close. Keep the transport open and drain the client's remaining bytes until it ends, so the
       alert is delivered before the socket's end and the client's write cannot park on a closed
       peer. This is an expected end for the missing-identity control, not a peer defect. */
    fprintf(stderr, "strict peer: the client identity was required and not presented\n");
    /* The alert is already on the socket; report it before entering the keep-open drain so the
       check can advance its harness bound only after the alert was sent. */
    printf("ALERT_SENT\n");
    fflush(stdout);
    char discard[1024];
    while (recv(client, discard, sizeof discard, 0) > 0) {
    }
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(client);
    return 0;
  }

  report_subject(ssl);

  if (!read_request_head(ssl)) {
    fprintf(stderr, "strict peer: the request head was not read\n");
    SSL_set_quiet_shutdown(ssl, 1);
    SSL_free(ssl);
    SSL_CTX_free(context);
    close(client);
    return 0;
  }

  static const char reply[] =
      "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
  int served = send_all(ssl, reply, sizeof reply - 1) &&
               send_all(ssl, fixed_body, sizeof fixed_body);
  if (!served) {
    fprintf(stderr, "strict peer: the response was not written\n");
  }
  (void)SSL_shutdown(ssl);
  SSL_free(ssl);
  SSL_CTX_free(context);
  close(client);
  return served ? 0 : 1;
}
