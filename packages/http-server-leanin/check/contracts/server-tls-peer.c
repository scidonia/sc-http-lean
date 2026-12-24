/*
  An independent OpenSSL client peer for the server-side TLS HTTP/1.1 route check.

  This process is built against OpenSSL's public SSL_CTX/SSL socket API and shares no code with
  the Lean TLS server bridge. It connects to a loopback server, verifies the server certificate
  against the supplied CA and host name, drives one TLS connection in the selected mode, and
  reports each observed fact as a `key=value` line on standard output.

  Modes:
    handshake              connect and handshake; on success perform one bounded read to collect
                           any post-handshake server alert; report common keys and close
    exchange               handshake, write request, read server plaintext to close_notify/EOF
    keepalive              handshake, write request1, read one Content-Length response, write
                           request2, read one Content-Length response, read to server close_notify
    clean-close            handshake, write request1, read one Content-Length response, send
                           close_notify, read to server close_notify
    peer-close-before-response
                           handshake, write request1, immediately send close_notify, read server
                           plaintext to server close_notify
    truncate               handshake, write request1, read one Content-Length response, close
                           the socket without sending close_notify

  Options:
    --connect <host:port>  server address (loopback)
    --ca <file>            trust anchor for verifying the server certificate
    --host <name>          server name to verify (default localhost)
    --alpn <list>          comma-separated ALPN protocols to offer
    --no-alpn              omit the ALPN extension
    --client-cert <file>   client certificate to present
    --client-key <file>    client private key matching --client-cert
    --min-version <v>      tls1.2 or tls1.3 (default tls1.3)
    --max-version <v>      tls1.2 or tls1.3 (default tls1.3)
    --mode <mode>          one of the modes above (default handshake)
    --request-hex <hex>    exact request bytes
    --request2-hex <hex>   exact second request bytes (keepalive mode)

  Common report keys after a handshake attempt:
    handshake_ok=1|0, selected_alpn=<string>, alert_in=<decimal>, server_verify_ok=1|0

  Socket operations are bounded by a 10-second timeout watchdog. Usage or setup errors exit 2;
  expected TLS refusals still exit 0 after reporting the observed alert, so the caller compares
  the structured report.
*/

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define PEER_SOCKET_TIMEOUT_SECONDS 10

typedef struct {
  char host[64];
  int port;
  const char *ca;
  const char *verify_host;
  const char *alpn;
  int no_alpn;
  const char *client_cert;
  const char *client_key;
  int min_version;
  int max_version;
  const char *mode;
  const char *request_hex;
  const char *request2_hex;
} peer_options;

static int g_alert_in;

static void report_str(const char *key, const char *value) {
  printf("%s=%s\n", key, value);
}

static void report_int(const char *key, long value) {
  printf("%s=%ld\n", key, value);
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
  opt->mode = "handshake";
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
    } else if (strcmp(arg, "--client-cert") == 0) {
      opt->client_cert = value;
    } else if (strcmp(arg, "--client-key") == 0) {
      opt->client_key = value;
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
    } else if (strcmp(arg, "--mode") == 0) {
      opt->mode = value;
    } else if (strcmp(arg, "--request-hex") == 0) {
      opt->request_hex = value;
    } else if (strcmp(arg, "--request2-hex") == 0) {
      opt->request2_hex = value;
    } else {
      fprintf(stderr, "peer: unknown option %s\n", arg);
      return 0;
    }
  }
  if (opt->port <= 0) {
    fprintf(stderr, "peer: --connect <host:port> is required\n");
    return 0;
  }
  if (opt->client_cert == NULL) {
    if (opt->client_key != NULL) {
      fprintf(stderr, "peer: --client-key requires --client-cert\n");
      return 0;
    }
  } else if (opt->client_key == NULL) {
    fprintf(stderr, "peer: --client-cert requires --client-key\n");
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
  if (opt->client_cert != NULL) {
    if (SSL_CTX_use_certificate_chain_file(ctx, opt->client_cert) != 1) {
      fprintf(stderr, "peer: could not load client certificate %s: %s\n", opt->client_cert,
              openssl_first_error());
      SSL_CTX_free(ctx);
      return NULL;
    }
    if (SSL_CTX_use_PrivateKey_file(ctx, opt->client_key, SSL_FILETYPE_PEM) != 1) {
      fprintf(stderr, "peer: could not load client key %s: %s\n", opt->client_key,
              openssl_first_error());
      SSL_CTX_free(ctx);
      return NULL;
    }
    if (SSL_CTX_check_private_key(ctx) != 1) {
      fprintf(stderr, "peer: client certificate and key do not match: %s\n", openssl_first_error());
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
  if (SSL_set_fd(ssl, fd) != 1) {
    SSL_free(ssl);
    return NULL;
  }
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

/* ---- TLS report helpers ---- */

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

/* ---- Plaintext receive helpers ---- */

typedef struct {
  unsigned char *data;
  size_t len;
  size_t cap;
} plain_buffer;

static int buffer_reserve(plain_buffer *buffer, size_t needed) {
  if (needed <= buffer->cap) return 1;
  size_t next = buffer->cap == 0 ? 1024 : buffer->cap;
  while (next < needed) next *= 2;
  unsigned char *grown = realloc(buffer->data, next);
  if (grown == NULL) return 0;
  buffer->data = grown;
  buffer->cap = next;
  return 1;
}

static int buffer_append(plain_buffer *buffer, const unsigned char *bytes, size_t length) {
  if (!buffer_reserve(buffer, buffer->len + length)) return 0;
  memcpy(buffer->data + buffer->len, bytes, length);
  buffer->len += length;
  return 1;
}

/* Read one chunk of server plaintext into the buffer. Returns 1 on bytes read, 0 when the
   server stream ended (close_notify or EOF/error). When the stream ended, *clean is set to 1
   only when an OpenSSL close_notify was received. */
static int buffer_read_once(SSL *ssl, plain_buffer *buffer, int *clean) {
  unsigned char chunk[16384];
  errno = 0;
  int count = SSL_read(ssl, chunk, (int)sizeof chunk);
  if (count > 0) {
    if (!buffer_append(buffer, chunk, (size_t)count)) return 0;
    return 1;
  }
  int error = SSL_get_error(ssl, count);
  int received_shutdown = (SSL_get_shutdown(ssl) & SSL_RECEIVED_SHUTDOWN) != 0;
  if (received_shutdown && (error == SSL_ERROR_ZERO_RETURN || error == SSL_ERROR_SYSCALL)) {
    *clean = 1;
  } else {
    *clean = 0;
  }
  ERR_clear_error();
  return 0;
}

/* Read server plaintext until the server's close_notify, an error, or EOF. */
static void read_server_stream(SSL *ssl, unsigned char **received, size_t *length, int *clean) {
  plain_buffer buffer;
  memset(&buffer, 0, sizeof buffer);
  int clean_close = 0;
  while (buffer_read_once(ssl, &buffer, &clean_close)) {
    /* keep reading */
  }
  *received = buffer.data;
  *length = buffer.len;
  *clean = clean_close;
}

static int find_header_end(const unsigned char *data, size_t len) {
  if (len < 4) return -1;
  for (size_t i = 0; i + 3 < len; i++) {
    if (data[i] == '\r' && data[i + 1] == '\n' && data[i + 2] == '\r' && data[i + 3] == '\n') {
      return (int)i;
    }
  }
  return -1;
}

static int ascii_ieq(const unsigned char *data, size_t len, const char *literal) {
  size_t literal_len = strlen(literal);
  if (len < literal_len) return 0;
  for (size_t i = 0; i < literal_len; i++) {
    unsigned char a = data[i];
    unsigned char b = (unsigned char)literal[i];
    if (a >= 'A' && a <= 'Z') a = (unsigned char)(a - 'A' + 'a');
    if (b >= 'A' && b <= 'Z') b = (unsigned char)(b - 'A' + 'a');
    if (a != b) return 0;
  }
  return 1;
}

/* Parse a complete HTTP/1.1 response framed by header termination and Content-Length. On
   success consumes exactly the response bytes from `buffer` into a fresh allocation. */
static int take_framed_response(SSL *ssl, plain_buffer *buffer, unsigned char **response,
                                size_t *response_len) {
  int header_end = find_header_end(buffer->data, buffer->len);
  while (header_end < 0) {
    int clean = 0;
    if (!buffer_read_once(ssl, buffer, &clean)) return 0;
    header_end = find_header_end(buffer->data, buffer->len);
  }
  size_t scan = 0;
  /* Skip the status line. */
  while (scan < (size_t)header_end &&
         !(buffer->data[scan] == '\r' && buffer->data[scan + 1] == '\n')) {
    scan++;
  }
  if (scan + 1 < (size_t)header_end) scan += 2;
  int found_length = 0;
  size_t content_length = 0;
  while (scan < (size_t)header_end) {
    size_t line_end = scan;
    while (line_end < (size_t)header_end &&
           !(buffer->data[line_end] == '\r' && buffer->data[line_end + 1] == '\n')) {
      line_end++;
    }
    size_t line_len = line_end - scan;
    if (line_len == 0) break;
    if (ascii_ieq(buffer->data + scan, line_len, "content-length:")) {
      size_t value_start = scan + strlen("content-length:");
      while (value_start < line_end &&
             (buffer->data[value_start] == ' ' || buffer->data[value_start] == '\t')) {
        value_start++;
      }
      size_t value_end = line_end;
      while (value_end > value_start &&
             (buffer->data[value_end - 1] == ' ' || buffer->data[value_end - 1] == '\t')) {
        value_end--;
      }
      if (value_end == value_start) return 0;
      size_t parsed = 0;
      for (size_t i = value_start; i < value_end; i++) {
        unsigned char c = buffer->data[i];
        if (c < '0' || c > '9') return 0;
        parsed = parsed * 10 + (size_t)(c - '0');
      }
      if (found_length && parsed != content_length) return 0;
      found_length = 1;
      content_length = parsed;
    }
    scan = line_end + 2;
  }
  if (!found_length) return 0;
  size_t total = (size_t)header_end + 4 + content_length;
  while (buffer->len < total) {
    int clean = 0;
    if (!buffer_read_once(ssl, buffer, &clean)) return 0;
  }
  unsigned char *bytes = malloc(total == 0 ? 1 : total);
  if (bytes == NULL) return 0;
  memcpy(bytes, buffer->data, total);
  size_t remaining = buffer->len - total;
  if (remaining > 0) memmove(buffer->data, buffer->data + total, remaining);
  buffer->len = remaining;
  *response = bytes;
  *response_len = total;
  return 1;
}

/* Drain the remaining server plaintext after a framed response, reporting the extra byte count
   (buffered leftovers plus new reads) and whether the server sent close_notify. */
static void drain_to_close(SSL *ssl, plain_buffer *buffer, size_t *extra_len, int *clean) {
  size_t extra = buffer->len;
  buffer->len = 0;
  int clean_close = 0;
  for (;;) {
    unsigned char chunk[16384];
    errno = 0;
    int count = SSL_read(ssl, chunk, (int)sizeof chunk);
    if (count > 0) {
      extra += (size_t)count;
      continue;
    }
    int error = SSL_get_error(ssl, count);
    int received_shutdown = (SSL_get_shutdown(ssl) & SSL_RECEIVED_SHUTDOWN) != 0;
    if (received_shutdown && (error == SSL_ERROR_ZERO_RETURN || error == SSL_ERROR_SYSCALL)) {
      clean_close = 1;
    } else {
      clean_close = 0;
    }
    ERR_clear_error();
    break;
  }
  *extra_len = extra;
  *clean = clean_close;
}

/* ---- Modes ---- */

static int run_mode(const peer_options *opt) {
  SSL_CTX *ctx = make_client_context(opt);
  if (ctx == NULL) return 2;
  int fd = connect_loopback(opt);
  if (fd < 0) {
    SSL_CTX_free(ctx);
    return 2;
  }
  g_alert_in = 0;
  SSL *ssl = new_client_ssl(ctx, opt, fd);
  if (ssl == NULL) {
    fprintf(stderr, "peer: could not create SSL object: %s\n", openssl_first_error());
    close(fd);
    SSL_CTX_free(ctx);
    return 2;
  }

  unsigned char *request = NULL;
  size_t request_len = 0;
  unsigned char *request2 = NULL;
  size_t request2_len = 0;
  int needs_request = strcmp(opt->mode, "handshake") != 0;
  if (needs_request) {
    if (opt->request_hex == NULL || !decode_hex(opt->request_hex, &request, &request_len)) {
      fprintf(stderr, "peer: --request-hex is required and must be even-length hex\n");
      SSL_free(ssl);
      close(fd);
      SSL_CTX_free(ctx);
      return 2;
    }
  }
  if (strcmp(opt->mode, "keepalive") == 0) {
    if (opt->request2_hex == NULL || !decode_hex(opt->request2_hex, &request2, &request2_len)) {
      fprintf(stderr, "peer: --request2-hex is required and must be even-length hex\n");
      free(request);
      SSL_free(ssl);
      close(fd);
      SSL_CTX_free(ctx);
      return 2;
    }
  }

  int rc = SSL_connect(ssl);
  int connect_ok = rc == 1;
  int status = 0;
  int fd_closed = 0;

  if (!connect_ok) {
    goto cleanup;
  }

  plain_buffer buffer;
  memset(&buffer, 0, sizeof buffer);

  if (strcmp(opt->mode, "handshake") == 0) {
    /* One bounded read collects a post-handshake server alert (for example a client
       certificate refusal reported after the client finishes its flight). */
    unsigned char scratch[256];
    int n = SSL_read(ssl, scratch, (int)sizeof scratch);
    if (n <= 0) ERR_clear_error();
  } else if (strcmp(opt->mode, "exchange") == 0) {
    if (!send_all_ssl(ssl, request, request_len)) {
      report_int("sent_len", 0);
    } else {
      report_int("sent_len", (long)request_len);
    }
    unsigned char *received = NULL;
    size_t received_len = 0;
    int clean = 0;
    read_server_stream(ssl, &received, &received_len, &clean);
    char *hex = encode_hex(received, received_len);
    report_int("received_len", (long)received_len);
    report_str("received_hex", hex == NULL ? "" : hex);
    report_int("received_shutdown", clean ? 1 : 0);
    free(hex);
    free(received);
  } else if (strcmp(opt->mode, "keepalive") == 0) {
    int sent1 = send_all_ssl(ssl, request, request_len);
    report_int("sent1_len", sent1 ? (long)request_len : 0);
    unsigned char *response1 = NULL;
    size_t response1_len = 0;
    int got1 = sent1 && take_framed_response(ssl, &buffer, &response1, &response1_len);
    char *hex1 = got1 ? encode_hex(response1, response1_len) : NULL;
    report_str("response1_hex", hex1 == NULL ? "" : hex1);
    int sent2 = got1 && send_all_ssl(ssl, request2, request2_len);
    report_int("sent2_len", sent2 ? (long)request2_len : 0);
    unsigned char *response2 = NULL;
    size_t response2_len = 0;
    int got2 = sent2 && take_framed_response(ssl, &buffer, &response2, &response2_len);
    char *hex2 = got2 ? encode_hex(response2, response2_len) : NULL;
    report_str("response2_hex", hex2 == NULL ? "" : hex2);
    size_t extra_len = 0;
    int clean = 0;
    if (got2) {
      drain_to_close(ssl, &buffer, &extra_len, &clean);
    }
    report_int("received_len", (long)extra_len);
    report_int("received_shutdown", clean ? 1 : 0);
    free(hex1);
    free(hex2);
    free(response1);
    free(response2);
  } else if (strcmp(opt->mode, "clean-close") == 0) {
    int sent1 = send_all_ssl(ssl, request, request_len);
    report_int("sent1_len", sent1 ? (long)request_len : 0);
    unsigned char *response1 = NULL;
    size_t response1_len = 0;
    int got1 = sent1 && take_framed_response(ssl, &buffer, &response1, &response1_len);
    char *hex1 = got1 ? encode_hex(response1, response1_len) : NULL;
    report_str("response1_hex", hex1 == NULL ? "" : hex1);
    int shutdown_ok = 0;
    if (got1) {
      int shutdown_rc = SSL_shutdown(ssl);
      if (shutdown_rc < 0) ERR_clear_error();
      shutdown_ok = 1;
    }
    report_int("peer_sent_shutdown", shutdown_ok);
    size_t extra_len = 0;
    int clean = 0;
    if (shutdown_ok) {
      drain_to_close(ssl, &buffer, &extra_len, &clean);
    }
    report_int("received_len", (long)extra_len);
    report_int("received_shutdown", clean ? 1 : 0);
    free(hex1);
    free(response1);
  } else if (strcmp(opt->mode, "peer-close-before-response") == 0) {
    int sent1 = send_all_ssl(ssl, request, request_len);
    report_int("sent1_len", sent1 ? (long)request_len : 0);
    int shutdown_rc = SSL_shutdown(ssl);
    if (shutdown_rc < 0) ERR_clear_error();
    report_int("peer_sent_shutdown", 1);
    unsigned char *received = NULL;
    size_t received_len = 0;
    int clean = 0;
    read_server_stream(ssl, &received, &received_len, &clean);
    char *hex = encode_hex(received, received_len);
    report_int("received_len", (long)received_len);
    report_str("response_hex", hex == NULL ? "" : hex);
    report_int("received_shutdown", clean ? 1 : 0);
    free(hex);
    free(received);
  } else if (strcmp(opt->mode, "truncate") == 0) {
    int sent1 = send_all_ssl(ssl, request, request_len);
    report_int("sent1_len", sent1 ? (long)request_len : 0);
    unsigned char *response1 = NULL;
    size_t response1_len = 0;
    int got1 = sent1 && take_framed_response(ssl, &buffer, &response1, &response1_len);
    char *hex1 = got1 ? encode_hex(response1, response1_len) : NULL;
    report_str("response1_hex", hex1 == NULL ? "" : hex1);
    report_int("sent_shutdown", 0);
    report_int("abrupt_closed", 1);
    SSL_set_quiet_shutdown(ssl, 1);
    close(fd);
    fd_closed = 1;
    free(hex1);
    free(response1);
  } else {
    fprintf(stderr, "peer: unknown mode %s\n", opt->mode);
    status = 2;
  }

  free(buffer.data);

cleanup:
  report_common(ssl, connect_ok);
  free(request);
  free(request2);
  SSL_free(ssl);
  if (!fd_closed) close(fd);
  SSL_CTX_free(ctx);
  return status;
}

int main(int argc, char **argv) {
  peer_options opt;
  if (!parse_options(argc, argv, &opt)) return 2;
  return run_mode(&opt);
}
