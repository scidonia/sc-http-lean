/*
  An independent OpenSSL client peer for the server-side TLS WebSocket upgrade route check.

  This process is built against OpenSSL's public SSL_CTX/SSL/BIO API and shares no code with
  the Lean TLS server bridge. It connects to a loopback server, verifies the server certificate
  against the supplied CA and host name, performs one TLS handshake with the requested ALPN offer
  and protocol version range, and reports the handshake facts as `key=value` lines on standard
  output. After a successful handshake it acts as a line-oriented TLS transport: each command on
  standard input carries hex bytes to send, a bounded read, a raw TCP injection, or a raw-wire
  marker, and each reply reports the received plaintext, end-of-stream, close_notify, and incoming
  alert state. It never parses HTTP, WebSocket, or HTTP/2.

  When `--raw-log <file>` is supplied, every raw TCP byte written to or read from the socket at
  the BIO boundary is recorded as a line-flushed `C <hex>` or `S <hex>` record, and `MARK <label>`
  appends `M <label>`.

  Options:
    --connect <host:port>  server address (loopback)
    --ca <file>            trust anchor for verifying the server certificate
    --host <name>          server name to verify (default localhost)
    --alpn <list>          comma-separated ALPN protocols to offer
    --no-alpn              omit the ALPN extension
    --min-version <v>      tls1.2 or tls1.3 (default tls1.3)
    --max-version <v>      tls1.2 or tls1.3 (default tls1.3)
    --raw-log <file>       record raw TCP wire bytes and markers to this file

  Handshake report lines:
    handshake_ok=1|0, selected_alpn=<string>, alert_in=<decimal>, server_verify_ok=1|0,
    then ready=1 after a successful handshake or closed=1 after a failed one.

  Commands after ready=1 (one reply line each):
    SEND <hex>     -> SENT <n> | SEND_ERROR <detail>
    READ <max>     -> RECV <hex> eof=<0|1> shutdown=<0|1> alert=<n>
    QUIET <ms>     -> QUIET <hex> idle=<0|1> eof=<0|1> shutdown=<0|1> alert=<n>
    SHUTDOWN       -> SHUTDOWN sent=1
    CLOSE          -> CLOSED
    ABORT          -> ABORTED
    INJECT <hex>   -> INJECTED <n> (raw bytes written directly to the TCP socket)
    MARK <label>   -> MARKED <label> (marker appended to the raw log)
    EXIT

  Socket operations are bounded by a 10-second timeout watchdog: a blocking read that times out
  reports `ERROR timeout` and exits 2. Usage or setup errors exit 2; expected TLS refusals exit 0
  after reporting the handshake facts and `closed=1`.
*/

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define PEER_SOCKET_TIMEOUT_SECONDS 10
#define PEER_READ_CHUNK 65536
#define PEER_LINE_LIMIT (4 * 1024 * 1024)

typedef struct {
  char host[64];
  int port;
  const char *ca;
  const char *verify_host;
  const char *alpn;
  int no_alpn;
  int min_version;
  int max_version;
  const char *raw_log;
} peer_options;

static int g_alert_in;
static FILE *g_raw_log = NULL;
static BIO_METHOD *g_log_method = NULL;

static void report_str(const char *key, const char *value) {
  printf("%s=%s\n", key, value);
  fflush(stdout);
}

static void report_int(const char *key, long value) {
  printf("%s=%ld\n", key, value);
  fflush(stdout);
}

static const char *openssl_first_error(void) {
  static char buffer[512];
  unsigned long code = ERR_get_error();
  if (code == 0) return "no OpenSSL error";
  ERR_error_string_n(code, buffer, sizeof buffer);
  return buffer;
}

static int hex_digit(int c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

static int decode_hex(const char *text, unsigned char **out, size_t *len_out) {
  size_t text_len = strlen(text);
  if ((text_len % 2) != 0) return 0;
  size_t len = text_len / 2;
  unsigned char *bytes = malloc(len == 0 ? 1 : len);
  if (bytes == NULL) return 0;
  for (size_t i = 0; i < len; i++) {
    int hi = hex_digit((unsigned char)text[2 * i]);
    int lo = hex_digit((unsigned char)text[2 * i + 1]);
    if (hi < 0 || lo < 0) {
      free(bytes);
      return 0;
    }
    bytes[i] = (unsigned char)((hi << 4) | lo);
  }
  *out = bytes;
  *len_out = len;
  return 1;
}

static char *encode_hex(const unsigned char *bytes, size_t length) {
  static const char digits[] = "0123456789abcdef";
  char *out = malloc(length * 2 + 1);
  if (out == NULL) return NULL;
  for (size_t i = 0; i < length; i++) {
    out[2 * i] = digits[(bytes[i] >> 4) & 0xf];
    out[2 * i + 1] = digits[bytes[i] & 0xf];
  }
  out[length * 2] = '\0';
  return out;
}

/* ---- Raw TCP wire log ---- */

static void log_hex_record(char direction, const unsigned char *bytes, size_t length) {
  if (g_raw_log == NULL || length == 0) return;
  static const char digits[] = "0123456789abcdef";
  fprintf(g_raw_log, "%c ", direction);
  for (size_t i = 0; i < length; i++) {
    fputc(digits[(bytes[i] >> 4) & 0xf], g_raw_log);
    fputc(digits[bytes[i] & 0xf], g_raw_log);
  }
  fputc('\n', g_raw_log);
  fflush(g_raw_log);
}

static void log_marker(const char *label) {
  if (g_raw_log == NULL) return;
  fprintf(g_raw_log, "M %s\n", label);
  fflush(g_raw_log);
}

typedef struct {
  BIO *inner;
} log_bio_state;

static int log_bio_write(BIO *bio, const char *buf, int len) {
  log_bio_state *state = (log_bio_state *)BIO_get_data(bio);
  if (state == NULL || state->inner == NULL) return -1;
  BIO_clear_retry_flags(bio);
  if (len > 0) log_hex_record('C', (const unsigned char *)buf, (size_t)len);
  int written = BIO_write(state->inner, buf, len);
  if (written <= 0 && BIO_should_retry(state->inner)) BIO_set_retry_write(bio);
  return written;
}

static int log_bio_read(BIO *bio, char *buf, int len) {
  log_bio_state *state = (log_bio_state *)BIO_get_data(bio);
  if (state == NULL || state->inner == NULL) return -1;
  BIO_clear_retry_flags(bio);
  int got = BIO_read(state->inner, buf, len);
  if (got > 0) log_hex_record('S', (const unsigned char *)buf, (size_t)got);
  if (got <= 0 && BIO_should_retry(state->inner)) BIO_set_retry_read(bio);
  return got;
}

static long log_bio_ctrl(BIO *bio, int cmd, long num, void *ptr) {
  log_bio_state *state = (log_bio_state *)BIO_get_data(bio);
  if (cmd == BIO_CTRL_FLUSH) return 1;
  if (state == NULL || state->inner == NULL) return 0;
  if (cmd == BIO_CTRL_EOF) return BIO_ctrl(state->inner, cmd, num, ptr);
  return BIO_ctrl(state->inner, cmd, num, ptr);
}

static int log_bio_create(BIO *bio) {
  BIO_set_init(bio, 1);
  BIO_set_data(bio, NULL);
  return 1;
}

static int log_bio_destroy(BIO *bio) {
  log_bio_state *state = (log_bio_state *)BIO_get_data(bio);
  if (state != NULL) {
    if (state->inner != NULL) BIO_free(state->inner);
    free(state);
  }
  BIO_set_data(bio, NULL);
  BIO_set_init(bio, 0);
  return 1;
}

static int init_log_bio_method(void) {
  if (g_log_method != NULL) return 1;
  int type = BIO_get_new_index() | BIO_TYPE_SOURCE_SINK;
  g_log_method = BIO_meth_new(type, "raw-log socket");
  if (g_log_method == NULL) return 0;
  if (!BIO_meth_set_write(g_log_method, log_bio_write) ||
      !BIO_meth_set_read(g_log_method, log_bio_read) ||
      !BIO_meth_set_ctrl(g_log_method, log_bio_ctrl) ||
      !BIO_meth_set_create(g_log_method, log_bio_create) ||
      !BIO_meth_set_destroy(g_log_method, log_bio_destroy)) {
    BIO_meth_free(g_log_method);
    g_log_method = NULL;
    return 0;
  }
  return 1;
}

static BIO *make_logging_bio(int fd) {
  if (!init_log_bio_method()) return NULL;
  BIO *inner = BIO_new_socket(fd, BIO_NOCLOSE);
  if (inner == NULL) return NULL;
  BIO *bio = BIO_new(g_log_method);
  if (bio == NULL) {
    BIO_free(inner);
    return NULL;
  }
  log_bio_state *state = malloc(sizeof *state);
  if (state == NULL) {
    BIO_free(bio);
    return NULL;
  }
  state->inner = inner;
  BIO_set_data(bio, state);
  BIO_set_init(bio, 1);
  return bio;
}

static int parse_version(const char *text, int *version) {
  if (strcmp(text, "tls1.2") == 0) {
    *version = TLS1_2_VERSION;
    return 1;
  }
  if (strcmp(text, "tls1.3") == 0) {
    *version = TLS1_3_VERSION;
    return 1;
  }
  return 0;
}

static int parse_connect(const char *text, char *host, size_t host_cap, int *port) {
  const char *colon = strrchr(text, ':');
  if (colon == NULL) return 0;
  size_t host_len = (size_t)(colon - text);
  if (host_len == 0 || host_len >= host_cap) return 0;
  memcpy(host, text, host_len);
  host[host_len] = '\0';
  errno = 0;
  char *end = NULL;
  long value = strtol(colon + 1, &end, 10);
  if (errno != 0 || end == colon + 1 || *end != '\0' || value <= 0 || value > 65535) return 0;
  *port = (int)value;
  return 1;
}

static int parse_options(int argc, char **argv, peer_options *opt) {
  memset(opt, 0, sizeof *opt);
  snprintf(opt->host, sizeof opt->host, "127.0.0.1");
  opt->verify_host = "localhost";
  opt->min_version = TLS1_3_VERSION;
  opt->max_version = TLS1_3_VERSION;
  for (int i = 1; i < argc; i++) {
    const char *arg = argv[i];
    if (strcmp(arg, "--no-alpn") == 0) {
      opt->no_alpn = 1;
      continue;
    }
    if (i + 1 >= argc) {
      fprintf(stderr, "peer: missing value for %s\n", arg);
      return 0;
    }
    const char *value = argv[++i];
    if (strcmp(arg, "--connect") == 0) {
      if (!parse_connect(value, opt->host, sizeof opt->host, &opt->port)) {
        fprintf(stderr, "peer: invalid --connect value %s\n", value);
        return 0;
      }
    } else if (strcmp(arg, "--ca") == 0) {
      opt->ca = value;
    } else if (strcmp(arg, "--host") == 0) {
      opt->verify_host = value;
    } else if (strcmp(arg, "--alpn") == 0) {
      opt->alpn = value;
    } else if (strcmp(arg, "--min-version") == 0) {
      if (!parse_version(value, &opt->min_version)) {
        fprintf(stderr, "peer: invalid --min-version value %s\n", value);
        return 0;
      }
    } else if (strcmp(arg, "--max-version") == 0) {
      if (!parse_version(value, &opt->max_version)) {
        fprintf(stderr, "peer: invalid --max-version value %s\n", value);
        return 0;
      }
    } else if (strcmp(arg, "--raw-log") == 0) {
      opt->raw_log = value;
    } else {
      fprintf(stderr, "peer: unknown option %s\n", arg);
      return 0;
    }
  }
  if (opt->port <= 0) {
    fprintf(stderr, "peer: --connect <host:port> is required\n");
    return 0;
  }
  if (opt->ca == NULL) {
    fprintf(stderr, "peer: --ca <file> is required\n");
    return 0;
  }
  if (!opt->no_alpn && opt->alpn == NULL) {
    fprintf(stderr, "peer: --alpn <list> or --no-alpn is required\n");
    return 0;
  }
  return 1;
}

/* ---- OpenSSL callbacks ---- */

static void info_callback(const SSL *ssl, int where, int ret) {
  (void)ssl;
  if ((where & SSL_CB_ALERT) != 0 && (where & SSL_CB_READ) != 0) {
    g_alert_in = ret & 0xff;
  }
}

static int apply_alpn_offer(SSL_CTX *ctx, const char *offer) {
  if (offer == NULL || *offer == '\0') return 1;
  unsigned char wire[1024];
  size_t used = 0;
  const char *cursor = offer;
  while (*cursor != '\0') {
    const char *comma = strchr(cursor, ',');
    size_t length = comma == NULL ? strlen(cursor) : (size_t)(comma - cursor);
    if (length == 0 || length > 255 || used + 1 + length > sizeof wire) return 0;
    wire[used++] = (unsigned char)length;
    memcpy(wire + used, cursor, length);
    used += length;
    if (comma == NULL) break;
    cursor = comma + 1;
    if (*cursor == '\0') return 0;
  }
  if (used == 0) return 1;
  return SSL_CTX_set_alpn_protos(ctx, wire, (unsigned int)used) == 0;
}

static SSL_CTX *make_client_context(const peer_options *opt) {
  SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
  if (ctx == NULL) {
    fprintf(stderr, "peer: SSL_CTX_new failed: %s\n", openssl_first_error());
    return NULL;
  }
  if (SSL_CTX_set_min_proto_version(ctx, opt->min_version) != 1 ||
      SSL_CTX_set_max_proto_version(ctx, opt->max_version) != 1) {
    fprintf(stderr, "peer: version setup failed: %s\n", openssl_first_error());
    SSL_CTX_free(ctx);
    return NULL;
  }
  SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
  if (opt->ca != NULL) {
    if (SSL_CTX_load_verify_locations(ctx, opt->ca, NULL) != 1) {
      fprintf(stderr, "peer: could not load CA %s: %s\n", opt->ca, openssl_first_error());
      SSL_CTX_free(ctx);
      return NULL;
    }
  }
  if (!opt->no_alpn && opt->alpn != NULL) {
    if (!apply_alpn_offer(ctx, opt->alpn)) {
      fprintf(stderr, "peer: invalid ALPN offer %s\n", opt->alpn);
      SSL_CTX_free(ctx);
      return NULL;
    }
  }
  SSL_CTX_set_info_callback(ctx, info_callback);
  return ctx;
}

static SSL *new_client_ssl(SSL_CTX *ctx, const peer_options *opt, int fd) {
  SSL *ssl = SSL_new(ctx);
  if (ssl == NULL) return NULL;
  BIO *bio = make_logging_bio(fd);
  if (bio == NULL) {
    SSL_free(ssl);
    return NULL;
  }
  SSL_set_bio(ssl, bio, bio);
  SSL_set_connect_state(ssl);
  if (opt->verify_host != NULL) {
    if (SSL_set_tlsext_host_name(ssl, opt->verify_host) != 1 ||
        SSL_set1_host(ssl, opt->verify_host) != 1) {
      SSL_free(ssl);
      return NULL;
    }
  }
  return ssl;
}

static int connect_loopback(const peer_options *opt) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    fprintf(stderr, "peer: socket failed: %s\n", strerror(errno));
    return -1;
  }
  struct timeval timeout;
  timeout.tv_sec = PEER_SOCKET_TIMEOUT_SECONDS;
  timeout.tv_usec = 0;
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout);
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_port = htons((uint16_t)opt->port);
  if (inet_pton(AF_INET, opt->host, &address.sin_addr) != 1) {
    fprintf(stderr, "peer: invalid loopback address %s\n", opt->host);
    close(fd);
    return -1;
  }
  if (connect(fd, (struct sockaddr *)&address, sizeof address) != 0) {
    fprintf(stderr, "peer: connect to %s:%d failed: %s\n", opt->host, opt->port,
            strerror(errno));
    close(fd);
    return -1;
  }
  return fd;
}

/* ---- Handshake report ---- */

static void report_alpn(SSL *ssl) {
  const unsigned char *selected = NULL;
  unsigned int length = 0;
  SSL_get0_alpn_selected(ssl, &selected, &length);
  char buffer[256];
  if (selected == NULL || length == 0) {
    buffer[0] = '\0';
  } else {
    size_t copy = length < sizeof buffer - 1 ? length : sizeof buffer - 1;
    memcpy(buffer, selected, copy);
    buffer[copy] = '\0';
  }
  report_str("selected_alpn", buffer);
}

static void report_common(SSL *ssl, int connect_ok) {
  int handshake_ok = (connect_ok && g_alert_in == 0) ? 1 : 0;
  int verify_ok = 0;
  if (handshake_ok) {
    X509 *peer = SSL_get1_peer_certificate(ssl);
    if (peer != NULL) {
      verify_ok = SSL_get_verify_result(ssl) == X509_V_OK ? 1 : 0;
      X509_free(peer);
    }
  }
  report_int("handshake_ok", handshake_ok);
  report_alpn(ssl);
  report_int("alert_in", g_alert_in);
  report_int("server_verify_ok", verify_ok);
}

/* ---- Plaintext I/O helpers ---- */

static int send_all_ssl(SSL *ssl, const unsigned char *data, size_t length) {
  size_t sent = 0;
  while (sent < length) {
    int count = SSL_write(ssl, data + sent, (int)(length - sent));
    if (count <= 0) {
      ERR_clear_error();
      return 0;
    }
    sent += (size_t)count;
  }
  return 1;
}

typedef struct {
  unsigned char *data;
  size_t len;
  int eof;
  int shutdown;
  int timeout;
  int idle;
} read_result;

static void read_result_free(read_result *result) {
  free(result->data);
  result->data = NULL;
  result->len = 0;
}

/* Report whether the SSL stream ended, and distinguish a received close_notify from a transport
   end. Returns 1 when the stream ended, 0 when the read failed for a non-end reason (timeout). */
static int classify_ssl_read_end(SSL *ssl, int ssl_error, read_result *result) {
  int received_shutdown = (SSL_get_shutdown(ssl) & SSL_RECEIVED_SHUTDOWN) != 0;
  if (ssl_error == SSL_ERROR_WANT_READ || ssl_error == SSL_ERROR_WANT_WRITE) {
    result->timeout = 1;
    return 0;
  }
  if (ssl_error == SSL_ERROR_ZERO_RETURN ||
      (ssl_error == SSL_ERROR_SYSCALL && received_shutdown)) {
    result->eof = 1;
    result->shutdown = received_shutdown ? 1 : 0;
    return 1;
  }
  if (ssl_error == SSL_ERROR_SYSCALL) {
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
      result->timeout = 1;
      return 0;
    }
    /* A transport end without close_notify. */
    result->eof = 1;
    result->shutdown = received_shutdown ? 1 : 0;
    return 1;
  }
  /* A TLS alert or other fatal error ends the stream. */
  result->eof = 1;
  result->shutdown = received_shutdown ? 1 : 0;
  return 1;
}

/* One bounded plaintext read of at most max_len octets. When no session data is buffered, the
   read blocks under the socket timeout. */
static read_result read_once(SSL *ssl, size_t max_len) {
  read_result result;
  memset(&result, 0, sizeof result);
  if (max_len == 0) max_len = 1;
  unsigned char *buffer = malloc(max_len);
  if (buffer == NULL) {
    result.timeout = 1;
    return result;
  }
  errno = 0;
  int count = SSL_read(ssl, buffer, (int)max_len);
  if (count > 0) {
    result.data = buffer;
    result.len = (size_t)count;
    return result;
  }
  int ssl_error = SSL_get_error(ssl, count);
  classify_ssl_read_end(ssl, ssl_error, &result);
  ERR_clear_error();
  free(buffer);
  return result;
}

static int wait_readable(SSL *ssl, int fd, int timeout_ms) {
  if (SSL_pending(ssl) > 0) return 1;
  struct pollfd pfd;
  pfd.fd = fd;
  pfd.events = POLLIN;
  pfd.revents = 0;
  for (;;) {
    int ready = poll(&pfd, 1, timeout_ms);
    if (ready > 0) return 1;
    if (ready == 0) return 0;
    if (errno == EINTR) continue;
    return 1;
  }
}

/* ---- Line-oriented command loop ---- */

static void print_read_tail(const read_result *result) {
  printf(" eof=%d shutdown=%d alert=%d\n", result->eof ? 1 : 0,
         result->shutdown ? 1 : 0, g_alert_in);
  fflush(stdout);
}

static void print_quiet_tail(const read_result *result) {
  printf(" idle=%d eof=%d shutdown=%d alert=%d\n", result->idle ? 1 : 0,
         result->eof ? 1 : 0, result->shutdown ? 1 : 0, g_alert_in);
  fflush(stdout);
}

/* Runs the command loop and returns the process exit status. */
static int command_loop(SSL *ssl, int *fd_ptr, int *shutdown_sent) {
  int fd = *fd_ptr;
  char *line = NULL;
  size_t cap = 0;
  int status = 0;
  for (;;) {
    ssize_t got = getline(&line, &cap, stdin);
    if (got < 0) {
      status = 0;
      break;
    }
    while (got > 0 && (line[got - 1] == '\n' || line[got - 1] == '\r')) {
      line[--got] = '\0';
    }
    if (strcmp(line, "EXIT") == 0) {
      status = 0;
      break;
    }
    if (strncmp(line, "SEND ", 5) == 0) {
      const char *hex = line + 5;
      unsigned char *bytes = NULL;
      size_t length = 0;
      if (!decode_hex(hex, &bytes, &length)) {
        printf("SEND_ERROR invalid hex\n");
        fflush(stdout);
        free(bytes);
        continue;
      }
      if (send_all_ssl(ssl, bytes, length)) {
        printf("SENT %zu\n", length);
      } else {
        printf("SEND_ERROR %s\n", openssl_first_error());
      }
      fflush(stdout);
      free(bytes);
      continue;
    }
    if (strncmp(line, "READ ", 5) == 0) {
      char *end = NULL;
      long max_len = strtol(line + 5, &end, 10);
      if (end == line + 5 || max_len <= 0) {
        printf("ERROR bad max\n");
        fflush(stdout);
        status = 2;
        break;
      }
      read_result result = read_once(ssl, (size_t)(max_len < PEER_READ_CHUNK ? max_len
                                                                              : PEER_READ_CHUNK));
      if (result.timeout) {
        printf("ERROR timeout\n");
        fflush(stdout);
        read_result_free(&result);
        status = 2;
        break;
      }
      char *hex = encode_hex(result.data, result.len);
      printf("RECV %s", hex == NULL ? "" : hex);
      print_read_tail(&result);
      free(hex);
      read_result_free(&result);
      continue;
    }
    if (strncmp(line, "QUIET ", 6) == 0) {
      char *end = NULL;
      long ms = strtol(line + 6, &end, 10);
      if (end == line + 6 || ms < 0) {
        printf("ERROR bad ms\n");
        fflush(stdout);
        status = 2;
        break;
      }
      if (!wait_readable(ssl, fd, (int)ms)) {
        read_result result;
        memset(&result, 0, sizeof result);
        result.idle = 1;
        printf("QUIET ");
        print_quiet_tail(&result);
        continue;
      }
      read_result result = read_once(ssl, PEER_READ_CHUNK);
      if (result.timeout) {
        printf("ERROR timeout\n");
        fflush(stdout);
        read_result_free(&result);
        status = 2;
        break;
      }
      char *hex = encode_hex(result.data, result.len);
      printf("QUIET %s", hex == NULL ? "" : hex);
      print_quiet_tail(&result);
      free(hex);
      read_result_free(&result);
      continue;
    }
    if (strcmp(line, "SHUTDOWN") == 0) {
      int rc = SSL_shutdown(ssl);
      if (rc < 0) ERR_clear_error();
      *shutdown_sent = 1;
      printf("SHUTDOWN sent=1\n");
      fflush(stdout);
      continue;
    }
    if (strcmp(line, "CLOSE") == 0) {
      if (!*shutdown_sent) {
        int rc = SSL_shutdown(ssl);
        if (rc < 0) ERR_clear_error();
        *shutdown_sent = 1;
      }
      printf("CLOSED\n");
      fflush(stdout);
      status = 0;
      break;
    }
    if (strcmp(line, "ABORT") == 0) {
      SSL_set_quiet_shutdown(ssl, 1);
      close(fd);
      fd = -1;
      *fd_ptr = -1;
      printf("ABORTED\n");
      fflush(stdout);
      status = 0;
      break;
    }
    if (strncmp(line, "INJECT ", 7) == 0) {
      unsigned char *bytes = NULL;
      size_t length = 0;
      if (!decode_hex(line + 7, &bytes, &length)) {
        printf("INJECT_ERROR invalid hex\n");
        fflush(stdout);
        free(bytes);
        status = 2;
        break;
      }
      size_t written = 0;
      int ok = 1;
      while (written < length) {
        ssize_t n = write(fd, bytes + written, length - written);
        if (n < 0) {
          if (errno == EINTR) continue;
          ok = 0;
          break;
        }
        written += (size_t)n;
      }
      free(bytes);
      if (!ok) {
        printf("INJECT_ERROR write failed\n");
        fflush(stdout);
        status = 2;
        break;
      }
      printf("INJECTED %zu\n", written);
      fflush(stdout);
      continue;
    }
    if (strncmp(line, "MARK ", 5) == 0) {
      const char *label = line + 5;
      log_marker(label);
      printf("MARKED %s\n", label);
      fflush(stdout);
      continue;
    }
    printf("ERROR unknown command\n");
    fflush(stdout);
    status = 2;
    break;
  }
  free(line);
  return status;
}

int main(int argc, char **argv) {
  setvbuf(stdout, NULL, _IOLBF, 0);
  peer_options opt;
  if (!parse_options(argc, argv, &opt)) return 2;
  if (opt.raw_log != NULL) {
    g_raw_log = fopen(opt.raw_log, "w");
    if (g_raw_log == NULL) {
      fprintf(stderr, "peer: could not open raw log %s: %s\n", opt.raw_log, strerror(errno));
      return 2;
    }
  }
  SSL_CTX *ctx = make_client_context(&opt);
  if (ctx == NULL) {
    if (g_raw_log != NULL) fclose(g_raw_log);
    return 2;
  }
  int fd = connect_loopback(&opt);
  if (fd < 0) {
    SSL_CTX_free(ctx);
    if (g_raw_log != NULL) fclose(g_raw_log);
    return 2;
  }
  g_alert_in = 0;
  SSL *ssl = new_client_ssl(ctx, &opt, fd);
  if (ssl == NULL) {
    fprintf(stderr, "peer: could not create SSL object: %s\n", openssl_first_error());
    close(fd);
    SSL_CTX_free(ctx);
    if (g_raw_log != NULL) fclose(g_raw_log);
    return 2;
  }

  int rc = SSL_connect(ssl);
  int connect_ok = rc == 1;
  report_common(ssl, connect_ok);
  if (!connect_ok) {
    /* Collect any post-handshake alert already on the wire before reporting the refusal. */
    ERR_clear_error();
    report_int("closed", 1);
    fflush(stdout);
    SSL_free(ssl);
    close(fd);
    SSL_CTX_free(ctx);
    if (g_raw_log != NULL) fclose(g_raw_log);
    return 0;
  }
  report_int("ready", 1);
  fflush(stdout);

  int shutdown_sent = 0;
  int status = command_loop(ssl, &fd, &shutdown_sent);
  if (fd >= 0) close(fd);
  SSL_free(ssl);
  SSL_CTX_free(ctx);
  if (g_raw_log != NULL) fclose(g_raw_log);
  return status < 0 ? 2 : status;
}
