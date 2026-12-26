/*
 * A loopback TLS peer for the client server-name override contract.
 *
 * The peer binds only 127.0.0.1 on an ephemeral port, prints `PORT <n>` followed by
 * `LISTENING`, and spawns one thread per accepted TCP connection so it keeps serving and
 * answering control commands while connections stay open. On standard input it accepts two
 * commands:
 *
 *   COUNT   print `ACCEPT_COUNT <n>`, `HANDSHAKE_COUNT <n>`, `REQUEST_COUNT <n>`,
 *           `REQUEST_BYTES <b>`, and `COUNT_END`, then flush
 *   STOP    print `DONE`, flush, and exit cleanly
 *
 * Every accepted connection is assigned a connection id and reported after a successful TLS
 * handshake as `CONN <id> ALPN <value|none> SNI <name|none>`; with `--require-client
 * --client-ca <pem>` it additionally prints `SUBJECT <RFC2253>` after verifying the client
 * certificate. A failed handshake prints `ALERT_SENT` when a client identity was required and
 * `HANDSHAKE_FAILED` otherwise. Every connection end prints `CONN <id> CLOSED`.
 *
 * Requests are served with keep-alive HTTP/1.1 or HTTP/2 according to the negotiated ALPN
 * (no ALPN serves HTTP/1.1). The response is `200` with a path-bound body equal to the request
 * path without its leading `/`, for every request on a connection until the client closes.
 * Each request is reported as `REQ <id> <http/1.1|h2> <path> AUTHORITY <value>`, where the
 * authority is the HTTP/1.1 `Host` header or the HTTP/2 `:authority` pseudo-header. Request
 * bytes count each HTTP/1.1 request head or each HTTP/2 request header block.
 *
 * Arguments:
 *   --cert <pem> --key <pem>
 *   --alpn h2|http1|none
 *   [--require-client --client-ca <pem>]
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

enum {
  ALPN_NONE = 0,
  ALPN_HTTP1 = 1,
  ALPN_H2 = 2
};

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;
static int server_ex_index = -1;

static void report_openssl(const char *what) {
  unsigned long error = ERR_get_error();
  if (error == 0) {
    fprintf(stderr, "tls-server-name-client peer: %s failed\n", what);
    return;
  }
  char text[256];
  ERR_error_string_n(error, text, sizeof text);
  fprintf(stderr, "tls-server-name-client peer: %s failed: %s\n", what, text);
  ERR_clear_error();
}

typedef struct {
  SSL_CTX *context;
  int require_client;
  int alpn_mode;
  unsigned long accepted;
  unsigned long handshakes;
  unsigned long requests;
  unsigned long long request_bytes;
  unsigned long next_connection_id;
} Server;

static void emit_line(const char *format, ...) {
  va_list args;
  pthread_mutex_lock(&output_lock);
  va_start(args, format);
  vprintf(format, args);
  va_end(args);
  printf("\n");
  fflush(stdout);
  pthread_mutex_unlock(&output_lock);
}

static int ssl_send_all(SSL *ssl, const void *data, size_t length) {
  const unsigned char *bytes = data;
  size_t sent = 0;
  while (sent < length) {
    int written = SSL_write(ssl, bytes + sent, (int)(length - sent));
    if (written <= 0)
      return 0;
    sent += (size_t)written;
  }
  return 1;
}

static int offered_has(const unsigned char *in, unsigned int inlen, const char *protocol) {
  size_t target = strlen(protocol);
  size_t pos = 0;
  while (pos < inlen) {
    size_t length = in[pos++];
    if (length > inlen - pos)
      break;
    if (length == target && memcmp(in + pos, protocol, target) == 0)
      return 1;
    pos += length;
  }
  return 0;
}

static int alpn_select_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
                          const unsigned char *in, unsigned int inlen, void *arg) {
  (void)arg;
  Server *server = (Server *)SSL_get_ex_data(ssl, server_ex_index);
  if (server == NULL)
    return SSL_TLSEXT_ERR_NOACK;
  const char *choice = NULL;
  if (server->alpn_mode == ALPN_H2) {
    if (offered_has(in, inlen, "h2"))
      choice = "h2";
  } else if (server->alpn_mode == ALPN_HTTP1) {
    if (offered_has(in, inlen, "http/1.1"))
      choice = "http/1.1";
  }
  if (choice == NULL)
    return SSL_TLSEXT_ERR_NOACK;
  *out = (const unsigned char *)choice;
  *outlen = (unsigned char)strlen(choice);
  return SSL_TLSEXT_ERR_OK;
}

static void format_subject(SSL *ssl, char *out, size_t capacity) {
  out[0] = '\0';
  X509 *peer = SSL_get1_peer_certificate(ssl);
  if (peer == NULL) {
    snprintf(out, capacity, "none");
    return;
  }
  X509_NAME *name = X509_get_subject_name(peer);
  BIO *bio = BIO_new(BIO_s_mem());
  if (name != NULL && bio != NULL &&
      X509_NAME_print_ex(bio, name, 0, XN_FLAG_RFC2253) >= 0) {
    char *data = NULL;
    long length = BIO_get_mem_data(bio, &data);
    if (length >= 0 && data != NULL) {
      size_t copy = (size_t)length < capacity - 1 ? (size_t)length : capacity - 1;
      memcpy(out, data, copy);
      out[copy] = '\0';
    } else {
      snprintf(out, capacity, "none");
    }
  } else {
    report_openssl("client subject");
    snprintf(out, capacity, "none");
  }
  BIO_free(bio);
  X509_free(peer);
}

typedef struct {
  SSL *ssl;
  unsigned char buffer[65536];
  size_t start;
  size_t end;
} Reader;

static int reader_fill(Reader *reader) {
  if (reader->start > 0) {
    memmove(reader->buffer, reader->buffer + reader->start, reader->end - reader->start);
    reader->end -= reader->start;
    reader->start = 0;
  }
  if (reader->end == sizeof reader->buffer)
    return 0;
  int received = SSL_read(reader->ssl, reader->buffer + reader->end,
                          (int)(sizeof reader->buffer - reader->end));
  if (received <= 0)
    return 0;
  reader->end += (size_t)received;
  return 1;
}

static int reader_read_exact(Reader *reader, unsigned char *out, size_t length) {
  while (reader->end - reader->start < length) {
    if (!reader_fill(reader))
      return 0;
  }
  if (length > 0)
    memcpy(out, reader->buffer + reader->start, length);
  reader->start += length;
  return 1;
}

static int reader_read_head(Reader *reader, unsigned char *out, size_t capacity,
                            size_t *length_out) {
  size_t scanned = 0;
  for (;;) {
    size_t available = reader->end - reader->start;
    size_t begin = scanned >= 3 ? scanned - 3 : 0;
    for (size_t i = begin; i + 4 <= available; i++) {
      if (memcmp(reader->buffer + reader->start + i, "\r\n\r\n", 4) == 0) {
        size_t total = i + 4;
        if (total > capacity)
          return 0;
        memcpy(out, reader->buffer + reader->start, total);
        *length_out = total;
        reader->start += total;
        return 1;
      }
    }
    scanned = available;
    if (!reader_fill(reader))
      return 0;
  }
}

static void record_request(Server *server, unsigned long connection_id, const char *protocol,
                           const char *path, const char *authority,
                           unsigned long long bytes) {
  pthread_mutex_lock(&output_lock);
  server->requests++;
  server->request_bytes += bytes;
  printf("REQ %lu %s %s AUTHORITY %s\n", connection_id, protocol, path, authority);
  fflush(stdout);
  pthread_mutex_unlock(&output_lock);
}

static const char *path_body(const char *path) {
  return path[0] == '/' ? path + 1 : path;
}

/* ---- HTTP/1.1 keep-alive ---- */

static void serve_h1(Server *server, SSL *ssl, unsigned long connection_id) {
  Reader reader;
  memset(&reader, 0, sizeof reader);
  reader.ssl = ssl;
  unsigned char head[65536];
  size_t head_length = 0;
  while (reader_read_head(&reader, head, sizeof head, &head_length)) {
    size_t line_end = 0;
    while (line_end + 1 < head_length &&
           !(head[line_end] == '\r' && head[line_end + 1] == '\n'))
      line_end++;
    char request_line[1024];
    size_t request_length = line_end < sizeof request_line - 1 ? line_end : sizeof request_line - 1;
    memcpy(request_line, head, request_length);
    request_line[request_length] = '\0';
    char method[32];
    char target[512];
    char version[32];
    char path[512] = "";
    if (sscanf(request_line, "%31s %511s %31s", method, target, version) >= 2)
      snprintf(path, sizeof path, "%s", target);
    char host[512] = "";
    size_t position = line_end + 2;
    while (position < head_length) {
      size_t eol = position;
      while (eol + 1 < head_length &&
             !(head[eol] == '\r' && head[eol + 1] == '\n'))
        eol++;
      if (eol == position)
        break;
      size_t line_length = eol - position;
      if (line_length >= 5 && strncasecmp((const char *)head + position, "Host:", 5) == 0) {
        size_t start = position + 5;
        while (start < eol && (head[start] == ' ' || head[start] == '\t'))
          start++;
        size_t end = eol;
        while (end > start && (head[end - 1] == ' ' || head[end - 1] == '\t'))
          end--;
        size_t copy = end - start;
        if (copy >= sizeof host)
          copy = sizeof host - 1;
        memcpy(host, head + start, copy);
        host[copy] = '\0';
        break;
      }
      position = eol + 2;
    }
    record_request(server, connection_id, "http/1.1", path, host,
                   (unsigned long long)head_length);
    const char *body = path_body(path);
    char response[1024];
    int response_length = snprintf(response, sizeof response,
      "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nContent-Type: text/plain\r\n\r\n%s",
      strlen(body), body);
    if (response_length <= 0 || (size_t)response_length >= sizeof response ||
        !ssl_send_all(ssl, response, (size_t)response_length))
      break;
  }
}

/* ---- HPACK decoding for request header blocks (literal without Huffman) ---- */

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

enum {
  HEADER_OTHER = 0,
  HEADER_PATH = 1,
  HEADER_AUTHORITY = 2
};

static int read_literal_field(const unsigned char *block, size_t length, size_t *position,
                              unsigned prefix_bits, int *kind_out,
                              const unsigned char **value_out, size_t *value_length_out) {
  size_t name_index = 0;
  if (read_integer(block, length, position, prefix_bits, &name_index) != 0)
    return -1;
  *kind_out = HEADER_OTHER;
  if (name_index == 0) {
    const unsigned char *name = NULL;
    size_t name_length = 0;
    if (read_string(block, length, position, &name, &name_length) != 0)
      return -1;
    if (name_length == 5 && memcmp(name, ":path", 5) == 0)
      *kind_out = HEADER_PATH;
    else if (name_length == 10 && memcmp(name, ":authority", 10) == 0)
      *kind_out = HEADER_AUTHORITY;
  } else if (name_index == 1) {
    *kind_out = HEADER_AUTHORITY;
  } else if (name_index == 4 || name_index == 5) {
    *kind_out = HEADER_PATH;
  }
  size_t value_length = 0;
  if (read_string(block, length, position, value_out, &value_length) != 0)
    return -1;
  *value_length_out = value_length;
  return 0;
}

static int copy_bounded(char *out, size_t capacity, const unsigned char *bytes, size_t length) {
  if (length + 1 > capacity)
    return -1;
  memcpy(out, bytes, length);
  out[length] = '\0';
  return 0;
}

static int decode_header_block(const unsigned char *block, size_t length, char *path_out,
                               size_t path_capacity, char *authority_out,
                               size_t authority_capacity) {
  size_t position = 0;
  int have_path = 0;
  int have_authority = 0;
  while (position < length) {
    unsigned char first = block[position];
    if ((first & 0x80u) != 0) {
      size_t index = 0;
      if (read_integer(block, length, &position, 7, &index) != 0)
        return -1;
      if (index == 4 && !have_path) {
        if (copy_bounded(path_out, path_capacity, (const unsigned char *)"/", 1) != 0)
          return -1;
        have_path = 1;
      } else if (index == 5 && !have_path) {
        static const char indexed_path[] = "/index.html";
        if (copy_bounded(path_out, path_capacity,
                         (const unsigned char *)indexed_path, strlen(indexed_path)) != 0)
          return -1;
        have_path = 1;
      }
    } else if ((first & 0x40u) != 0) {
      int kind = HEADER_OTHER;
      const unsigned char *value = NULL;
      size_t value_length = 0;
      if (read_literal_field(block, length, &position, 6, &kind, &value, &value_length) != 0)
        return -1;
      if (kind == HEADER_PATH && !have_path) {
        if (copy_bounded(path_out, path_capacity, value, value_length) != 0)
          return -1;
        have_path = 1;
      } else if (kind == HEADER_AUTHORITY && !have_authority) {
        if (copy_bounded(authority_out, authority_capacity, value, value_length) != 0)
          return -1;
        have_authority = 1;
      }
    } else if ((first & 0x20u) != 0) {
      size_t table_size = 0;
      if (read_integer(block, length, &position, 5, &table_size) != 0)
        return -1;
      (void)table_size;
    } else {
      int kind = HEADER_OTHER;
      const unsigned char *value = NULL;
      size_t value_length = 0;
      if (read_literal_field(block, length, &position, 4, &kind, &value, &value_length) != 0)
        return -1;
      if (kind == HEADER_PATH && !have_path) {
        if (copy_bounded(path_out, path_capacity, value, value_length) != 0)
          return -1;
        have_path = 1;
      } else if (kind == HEADER_AUTHORITY && !have_authority) {
        if (copy_bounded(authority_out, authority_capacity, value, value_length) != 0)
          return -1;
        have_authority = 1;
      }
    }
  }
  return (have_path && have_authority) ? 0 : -1;
}

/* ---- HTTP/2 ---- */

static int send_h2_frame(SSL *ssl, unsigned type, unsigned flags, uint32_t stream_id,
                         const unsigned char *payload, size_t length) {
  unsigned char frame[9];
  frame[0] = (unsigned char)((length >> 16) & 0xffu);
  frame[1] = (unsigned char)((length >> 8) & 0xffu);
  frame[2] = (unsigned char)(length & 0xffu);
  frame[3] = (unsigned char)type;
  frame[4] = (unsigned char)flags;
  frame[5] = (unsigned char)((stream_id >> 24) & 0x7fu);
  frame[6] = (unsigned char)((stream_id >> 16) & 0xffu);
  frame[7] = (unsigned char)((stream_id >> 8) & 0xffu);
  frame[8] = (unsigned char)(stream_id & 0xffu);
  if (!ssl_send_all(ssl, frame, sizeof frame))
    return 0;
  if (length > 0 && !ssl_send_all(ssl, payload, length))
    return 0;
  return 1;
}

static int read_h2_frame(Reader *reader, unsigned char header[9], unsigned char **payload_out,
                         size_t *length_out) {
  if (!reader_read_exact(reader, header, 9))
    return 0;
  size_t length = ((size_t)header[0] << 16) | ((size_t)header[1] << 8) | (size_t)header[2];
  if (length > (1u << 20))
    return 0;
  unsigned char *payload = NULL;
  if (length > 0) {
    payload = malloc(length);
    if (payload == NULL)
      return 0;
    if (!reader_read_exact(reader, payload, length)) {
      free(payload);
      return 0;
    }
  }
  *payload_out = payload;
  *length_out = length;
  return 1;
}

static uint32_t frame_stream_id(const unsigned char *header) {
  return ((uint32_t)(header[5] & 0x7fu) << 24) | ((uint32_t)header[6] << 16) |
         ((uint32_t)header[7] << 8) | (uint32_t)header[8];
}

static void serve_h2(Server *server, SSL *ssl, unsigned long connection_id) {
  static const unsigned char client_preface[24] = {
    'P', 'R', 'I', ' ', '*', ' ', 'H', 'T', 'T', 'P', '/', '2', '.', '0', '\r', '\n',
    '\r', '\n', 'S', 'M', '\r', '\n', '\r', '\n'};
  Reader reader;
  memset(&reader, 0, sizeof reader);
  reader.ssl = ssl;

  /* Server initial SETTINGS, sent right after the handshake. */
  if (!send_h2_frame(ssl, 0x4, 0, 0, NULL, 0))
    return;
  unsigned char preface[24];
  if (!reader_read_exact(&reader, preface, sizeof preface))
    return;
  if (memcmp(preface, client_preface, sizeof client_preface) != 0)
    return;

  unsigned char header[9];
  unsigned char *payload = NULL;
  size_t length = 0;
  if (!read_h2_frame(&reader, header, &payload, &length))
    return;
  int first_settings = header[3] == 0x4 && (header[4] & 0x1) == 0;
  free(payload);
  if (!first_settings)
    return;
  if (!send_h2_frame(ssl, 0x4, 0x1, 0, NULL, 0))
    return;

  for (;;) {
    payload = NULL;
    length = 0;
    if (!read_h2_frame(&reader, header, &payload, &length))
      break;
    unsigned type = header[3];
    unsigned flags = header[4];
    uint32_t stream_id = frame_stream_id(header);
    if (type == 0x1) {
      if (stream_id == 0 || (stream_id & 1u) == 0) {
        free(payload);
        break;
      }
      unsigned char *block = NULL;
      size_t block_length = length;
      if ((flags & 0x4u) != 0) {
        block = payload;
        payload = NULL;
      } else {
        size_t capacity = block_length > 0 ? block_length : 1;
        block = malloc(capacity);
        if (block == NULL) {
          free(payload);
          break;
        }
        if (block_length > 0)
          memcpy(block, payload, block_length);
        free(payload);
        payload = NULL;
        int complete = 0;
        while (!complete) {
          unsigned char next_header[9];
          unsigned char *next_payload = NULL;
          size_t next_length = 0;
          if (!read_h2_frame(&reader, next_header, &next_payload, &next_length))
            break;
          if (next_header[3] != 0x9 || frame_stream_id(next_header) != stream_id) {
            free(next_payload);
            break;
          }
          unsigned char *grown = realloc(block, capacity + next_length);
          if (grown == NULL) {
            free(next_payload);
            break;
          }
          block = grown;
          if (next_length > 0)
            memcpy(block + capacity, next_payload, next_length);
          capacity += next_length;
          block_length += next_length;
          complete = (next_header[4] & 0x4u) != 0;
          free(next_payload);
        }
        if (!complete) {
          free(block);
          break;
        }
      }
      char path[512] = "";
      char authority[512] = "";
      int decoded = decode_header_block(block, block_length, path, sizeof path,
                                        authority, sizeof authority) == 0;
      if (!decoded) {
        free(block);
        emit_line("H2_DECODE_ERROR %lu", connection_id);
        break;
      }
      record_request(server, connection_id, "h2", path, authority,
                     (unsigned long long)block_length);
      free(block);
      const char *body = path_body(path);
      size_t body_length = strlen(body);
      static const unsigned char status_ok[] = {0x88};
      unsigned header_flags = 0x4u | (body_length == 0 ? 0x1u : 0u);
      if (!send_h2_frame(ssl, 0x1, header_flags, stream_id, status_ok, sizeof status_ok))
        break;
      if (body_length > 0 &&
          !send_h2_frame(ssl, 0x0, 0x1, stream_id,
                         (const unsigned char *)body, body_length))
        break;
      continue;
    }
    if (type == 0x4) {
      if ((flags & 0x1u) == 0 &&
          !send_h2_frame(ssl, 0x4, 0x1, 0, NULL, 0)) {
        free(payload);
        break;
      }
    } else if (type == 0x6) {
      if ((flags & 0x1u) == 0 && length == 8 &&
          !send_h2_frame(ssl, 0x6, 0x1, 0, payload, 8)) {
        free(payload);
        break;
      }
    }
    free(payload);
  }
}

/* ---- Connection handling ---- */

typedef struct {
  Server *server;
  int fd;
  unsigned long connection_id;
} ConnectionArg;

static void *connection_thread(void *argument) {
  ConnectionArg *arg = (ConnectionArg *)argument;
  Server *server = arg->server;
  int fd = arg->fd;
  unsigned long connection_id = arg->connection_id;
  free(arg);

  SSL *ssl = SSL_new(server->context);
  if (ssl == NULL) {
    report_openssl("SSL_new");
    emit_line("HANDSHAKE_FAILED");
    close(fd);
    emit_line("CONN %lu CLOSED", connection_id);
    return NULL;
  }
  if (SSL_set_fd(ssl, fd) != 1) {
    report_openssl("SSL_set_fd");
    SSL_free(ssl);
    close(fd);
    emit_line("HANDSHAKE_FAILED");
    emit_line("CONN %lu CLOSED", connection_id);
    return NULL;
  }
  SSL_set_ex_data(ssl, server_ex_index, server);
  if (SSL_accept(ssl) != 1) {
    int require_client = server->require_client;
    ERR_clear_error();
    if (require_client)
      emit_line("ALERT_SENT");
    else
      emit_line("HANDSHAKE_FAILED");
    SSL_free(ssl);
    /* Half-close and drain rather than closing with unread peer bytes, so the queued TLS
     * alert reaches the client as the typed TLS refusal instead of a TCP reset. */
    (void)shutdown(fd, SHUT_WR);
    unsigned char drain[1024];
    while (read(fd, drain, sizeof drain) > 0) {
    }
    close(fd);
    emit_line("CONN %lu CLOSED", connection_id);
    return NULL;
  }

  char alpn[32] = "none";
  const unsigned char *selected = NULL;
  unsigned selected_length = 0;
  SSL_get0_alpn_selected(ssl, &selected, &selected_length);
  if (selected_length > 0 && selected_length < sizeof alpn) {
    memcpy(alpn, selected, selected_length);
    alpn[selected_length] = '\0';
  }
  const char *sni = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
  if (sni == NULL || sni[0] == '\0')
    sni = "none";
  char subject[512];
  subject[0] = '\0';
  if (server->require_client)
    format_subject(ssl, subject, sizeof subject);

  pthread_mutex_lock(&output_lock);
  server->handshakes++;
  printf("CONN %lu ALPN %s SNI %s\n", connection_id, alpn, sni);
  if (server->require_client)
    printf("SUBJECT %s\n", subject[0] == '\0' ? "none" : subject);
  fflush(stdout);
  pthread_mutex_unlock(&output_lock);

  if (strcmp(alpn, "h2") == 0)
    serve_h2(server, ssl, connection_id);
  else
    serve_h1(server, ssl, connection_id);

  (void)SSL_shutdown(ssl);
  SSL_free(ssl);
  close(fd);
  emit_line("CONN %lu CLOSED", connection_id);
  return NULL;
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);
  const char *cert = NULL;
  const char *key = NULL;
  const char *client_ca = NULL;
  int require_client = 0;
  int alpn_mode = ALPN_NONE;
  for (int i = 1; i < argc; i++) {
    const char *flag = argv[i];
    if (strcmp(flag, "--require-client") == 0) {
      require_client = 1;
      continue;
    }
    if (i + 1 >= argc) {
      fprintf(stderr, "tls-server-name-client peer: %s needs a value\n", flag);
      return 2;
    }
    const char *value = argv[++i];
    if (strcmp(flag, "--cert") == 0)
      cert = value;
    else if (strcmp(flag, "--key") == 0)
      key = value;
    else if (strcmp(flag, "--client-ca") == 0)
      client_ca = value;
    else if (strcmp(flag, "--alpn") == 0) {
      if (strcmp(value, "h2") == 0)
        alpn_mode = ALPN_H2;
      else if (strcmp(value, "http1") == 0)
        alpn_mode = ALPN_HTTP1;
      else if (strcmp(value, "none") == 0)
        alpn_mode = ALPN_NONE;
      else {
        fprintf(stderr, "tls-server-name-client peer: unknown ALPN mode %s\n", value);
        return 2;
      }
    } else {
      fprintf(stderr, "tls-server-name-client peer: unknown argument %s\n", flag);
      return 2;
    }
  }
  if (cert == NULL || key == NULL) {
    fprintf(stderr, "tls-server-name-client peer: --cert and --key are required\n");
    return 2;
  }
  if (require_client && client_ca == NULL) {
    fprintf(stderr, "tls-server-name-client peer: --require-client needs --client-ca\n");
    return 2;
  }
  server_ex_index = SSL_get_ex_new_index(0, NULL, NULL, NULL, NULL);
  if (server_ex_index < 0) {
    report_openssl("SSL_get_ex_new_index");
    return 1;
  }

  Server server;
  memset(&server, 0, sizeof server);
  server.require_client = require_client;
  server.alpn_mode = alpn_mode;
  server.context = SSL_CTX_new(TLS_server_method());
  if (server.context == NULL) {
    report_openssl("SSL_CTX_new");
    return 1;
  }
  if (require_client) {
    if (SSL_CTX_set_min_proto_version(server.context, TLS1_3_VERSION) != 1 ||
        SSL_CTX_set_max_proto_version(server.context, TLS1_3_VERSION) != 1) {
      report_openssl("TLS 1.3 bounds");
      SSL_CTX_free(server.context);
      return 1;
    }
    if (SSL_CTX_load_verify_locations(server.context, client_ca, NULL) != 1) {
      report_openssl("client CA");
      SSL_CTX_free(server.context);
      return 1;
    }
    SSL_CTX_set_verify(server.context,
                       SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
  } else {
    SSL_CTX_set_min_proto_version(server.context, TLS1_2_VERSION);
  }
  if (alpn_mode != ALPN_NONE)
    SSL_CTX_set_alpn_select_cb(server.context, alpn_select_cb, NULL);
  if (SSL_CTX_use_certificate_chain_file(server.context, cert) != 1 ||
      SSL_CTX_use_PrivateKey_file(server.context, key, SSL_FILETYPE_PEM) != 1 ||
      SSL_CTX_check_private_key(server.context) != 1) {
    report_openssl("server credentials");
    SSL_CTX_free(server.context);
    return 1;
  }

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("tls-server-name-client peer: socket");
    SSL_CTX_free(server.context);
    return 1;
  }
  int reuse = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
  struct sockaddr_in address;
  memset(&address, 0, sizeof address);
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&address, sizeof address) != 0) {
    perror("tls-server-name-client peer: bind");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  if (listen(listener, 16) != 0) {
    perror("tls-server-name-client peer: listen");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  struct sockaddr_in bound;
  socklen_t bound_length = sizeof bound;
  if (getsockname(listener, (struct sockaddr *)&bound, &bound_length) != 0) {
    perror("tls-server-name-client peer: getsockname");
    close(listener);
    SSL_CTX_free(server.context);
    return 1;
  }
  printf("PORT %d\n", (int)ntohs(bound.sin_port));
  printf("LISTENING\n");
  fflush(stdout);

  char line[256];
  size_t line_used = 0;
  for (;;) {
    struct pollfd fds[2];
    fds[0].fd = listener;
    fds[0].events = POLLIN;
    fds[0].revents = 0;
    fds[1].fd = STDIN_FILENO;
    fds[1].events = POLLIN;
    fds[1].revents = 0;
    int ready = poll(fds, 2, -1);
    if (ready < 0) {
      if (errno == EINTR)
        continue;
      perror("tls-server-name-client peer: poll");
      break;
    }
    if (fds[0].revents & POLLIN) {
      int client = accept(listener, NULL, NULL);
      if (client >= 0) {
        ConnectionArg *arg = malloc(sizeof *arg);
        if (arg == NULL) {
          close(client);
          continue;
        }
        pthread_t thread;
        pthread_mutex_lock(&output_lock);
        server.accepted++;
        unsigned long connection_id = server.next_connection_id++;
        pthread_mutex_unlock(&output_lock);
        arg->server = &server;
        arg->fd = client;
        arg->connection_id = connection_id;
        if (pthread_create(&thread, NULL, connection_thread, arg) != 0) {
          close(client);
          free(arg);
        } else {
          pthread_detach(thread);
        }
      }
    }
    if (fds[1].revents & (POLLIN | POLLHUP)) {
      char chunk[128];
      ssize_t got = read(STDIN_FILENO, chunk, sizeof chunk);
      if (got <= 0)
        break;
      for (ssize_t i = 0; i < got; i++) {
        char c = chunk[i];
        if (c == '\n') {
          line[line_used] = '\0';
          line_used = 0;
          if (strcmp(line, "COUNT") == 0) {
            pthread_mutex_lock(&output_lock);
            printf("ACCEPT_COUNT %lu\n", server.accepted);
            printf("HANDSHAKE_COUNT %lu\n", server.handshakes);
            printf("REQUEST_COUNT %lu\n", server.requests);
            printf("REQUEST_BYTES %llu\n", server.request_bytes);
            printf("COUNT_END\n");
            fflush(stdout);
            pthread_mutex_unlock(&output_lock);
          } else if (strcmp(line, "STOP") == 0) {
            pthread_mutex_lock(&output_lock);
            printf("DONE\n");
            fflush(stdout);
            pthread_mutex_unlock(&output_lock);
            close(listener);
            _exit(0);
          }
        } else if (line_used + 1 < sizeof line) {
          line[line_used++] = c;
        }
      }
    }
  }
  close(listener);
  SSL_CTX_free(server.context);
  return 0;
}
