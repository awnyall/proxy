#define _POSIX_C_SOURCE 200809L

#include "http.h"

#include <ctype.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

static int is_tchar(unsigned char c) {
    if (isalnum(c)) return 1;
    switch (c) {
        case '!': case '#': case '$': case '%': case '&': case '\'':
        case '*': case '+': case '-': case '.': case '^': case '_':
        case '`': case '|': case '~':
            return 1;
        default:
            return 0;
    }
}

static int validate_token(const char *s, size_t len) {
    if (len == 0) return 0;
    for (size_t i = 0; i < len; i++) {
        if (!is_tchar((unsigned char)s[i])) return 0;
    }
    return 1;
}

static int validate_header_value(const char *s, size_t len) {
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if ((c < 0x20 && c != '\t') || c == 0x7F) return 0;
    }
    return 1;
}

static int parse_strict_size(const char *s, size_t len, size_t *out) {
    size_t start = 0;
    while (start < len && (s[start] == ' ' || s[start] == '\t')) start++;
    size_t end = len;
    while (end > start && (s[end - 1] == ' ' || s[end - 1] == '\t')) end--;
    if (start >= end) return -1;

    size_t val = 0;
    for (size_t i = start; i < end; i++) {
        if (s[i] < '0' || s[i] > '9') return -1;
        size_t digit = (size_t)(s[i] - '0');
        if (val > (SIZE_MAX - digit) / 10) return -1;
        val = val * 10 + digit;
    }
    *out = val;
    return 0;
}

static int parse_authority(const char *auth, size_t auth_len,
                           char *host_out, size_t host_cap,
                           char *port_out, size_t port_cap) {
    if (auth_len == 0) return -1;
    memcpy(port_out, "80", 3);

    const char *host_start = auth;
    size_t host_len = 0;
    const char *port_start = NULL;
    size_t port_len = 0;

    if (auth[0] == '[') {
        const char *rb = memchr(auth, ']', auth_len);
        if (!rb || rb == auth + 1) return -1;
        host_start = auth + 1;
        host_len = (size_t)(rb - host_start);
        size_t rest = auth_len - (size_t)((rb + 1) - auth);
        if (rest > 0) {
            if (rb[1] != ':' || rest < 2) return -1;
            port_start = rb + 2;
            port_len = rest - 1;
        }
    } else {
        const char *colon = memchr(auth, ':', auth_len);
        if (colon) {
            if (memchr(colon + 1, ':', auth_len - (size_t)((colon + 1) - auth)) != NULL) {
                return -1;
            }
            host_len = (size_t)(colon - auth);
            port_start = colon + 1;
            port_len = auth_len - (size_t)((colon + 1) - auth);
            if (port_len == 0) return -1;
        } else {
            host_len = auth_len;
        }
    }

    if (host_len == 0 || host_len >= host_cap) return -1;
    for (size_t i = 0; i < host_len; i++) {
        unsigned char c = (unsigned char)host_start[i];
        if (c <= 0x20 || c >= 0x7F || c == '/' || c == '?' || c == '#') return -1;
        host_out[i] = (char)tolower(c);
    }
    host_out[host_len] = '\0';

    if (port_start) {
        if (port_len == 0 || port_len >= port_cap) return -1;
        size_t port_num = 0;
        if (parse_strict_size(port_start, port_len, &port_num) != 0) return -1;
        if (port_num == 0 || port_num > 65535) return -1;
        snprintf(port_out, port_cap, "%zu", port_num);
    }

    return 0;
}

static int contains_ci(const char *haystack, size_t hlen, const char *needle) {
    size_t nlen = strlen(needle);
    if (nlen == 0 || hlen < nlen) return 0;
    for (size_t i = 0; i <= hlen - nlen; i++) {
        if (strncasecmp(haystack + i, needle, nlen) == 0) {
            return 1;
        }
    }
    return 0;
}

size_t http_find_header_end(const char *buf, size_t len) {
    if (len < 4) return 0;
    for (size_t i = 0; i <= len - 4; i++) {
        if (buf[i] == '\r' && buf[i + 1] == '\n' &&
            buf[i + 2] == '\r' && buf[i + 3] == '\n') {
            return i + 4;
        }
    }
    return 0;
}

HttpParseResult http_parse_and_build_request(const char *req_buf, size_t hdr_len,
                                             HttpRequest *req,
                                             char *out_req, size_t out_req_cap,
                                             size_t *out_req_len) {
    memset(req, 0, sizeof(*req));
    *out_req_len = 0;

    if (!req_buf || hdr_len < 4 || hdr_len > MAX_REQ_HDR_SIZE) {
        return HTTP_PARSE_BAD_REQUEST;
    }

    const char *line_end = NULL;
    for (size_t i = 0; i + 1 < hdr_len; i++) {
        if (req_buf[i] == '\r' && req_buf[i + 1] == '\n') {
            line_end = req_buf + i;
            break;
        }
    }
    if (!line_end || line_end == req_buf) {
        return HTTP_PARSE_BAD_REQUEST;
    }

    size_t first_len = (size_t)(line_end - req_buf);
    const char *sp1 = memchr(req_buf, ' ', first_len);
    if (!sp1 || sp1 == req_buf) return HTTP_PARSE_BAD_REQUEST;
    size_t method_len = (size_t)(sp1 - req_buf);
    if (!validate_token(req_buf, method_len) || method_len >= sizeof(req->method_str)) {
        return HTTP_PARSE_BAD_REQUEST;
    }

    const char *target_start = sp1 + 1;
    size_t rem1 = first_len - (size_t)(target_start - req_buf);
    const char *sp2 = memchr(target_start, ' ', rem1);
    if (!sp2 || sp2 == target_start) return HTTP_PARSE_BAD_REQUEST;
    size_t target_len = (size_t)(sp2 - target_start);
    if (target_len == 0 || target_len >= MAX_URL_LEN) return HTTP_PARSE_BAD_REQUEST;

    const char *ver_start = sp2 + 1;
    size_t ver_len = first_len - (size_t)(ver_start - req_buf);
    if (memchr(ver_start, ' ', ver_len) != NULL) return HTTP_PARSE_BAD_REQUEST;
    if (!((ver_len == 8 && memcmp(ver_start, "HTTP/1.0", 8) == 0) ||
          (ver_len == 8 && memcmp(ver_start, "HTTP/1.1", 8) == 0))) {
        return HTTP_PARSE_BAD_REQUEST;
    }

    memcpy(req->method_str, req_buf, method_len);
    req->method_str[method_len] = '\0';

    if (strcmp(req->method_str, "GET") == 0) {
        req->method = HTTP_METHOD_GET;
    } else if (strcmp(req->method_str, "PUT") == 0) {
        req->method = HTTP_METHOD_PUT;
    } else if (strcmp(req->method_str, "POST") == 0) {
        req->method = HTTP_METHOD_POST;
    } else if (strcmp(req->method_str, "DELETE") == 0) {
        req->method = HTTP_METHOD_DELETE;
    } else {
        return HTTP_PARSE_UNSUPPORTED_METHOD;
    }

    const char *hash = memchr(target_start, '#', target_len);
    if (hash) {
        target_len = (size_t)(hash - target_start);
        if (target_len == 0) return HTTP_PARSE_BAD_REQUEST;
    }

    int has_authority_from_uri = 0;
    const char *path_start = NULL;
    size_t path_len = 0;

    if (target_len >= 7 && strncasecmp(target_start, "http://", 7) == 0) {
        const char *p = target_start + 7;
        size_t rem = target_len - 7;
        const char *slash = memchr(p, '/', rem);
        const char *qmark = memchr(p, '?', rem);
        const char *auth_end = p + rem;
        if (slash && slash < auth_end) auth_end = slash;
        if (qmark && qmark < auth_end) auth_end = qmark;

        size_t auth_len = (size_t)(auth_end - p);
        if (parse_authority(p, auth_len, req->host, sizeof(req->host),
                            req->port, sizeof(req->port)) != 0) {
            return HTTP_PARSE_BAD_REQUEST;
        }
        has_authority_from_uri = 1;

        if (slash && slash == auth_end) {
            path_start = slash;
            path_len = rem - auth_len;
        }
    } else if (target_start[0] == '/') {
        path_start = target_start;
        path_len = target_len;
    } else {
        return HTTP_PARSE_BAD_REQUEST;
    }

    char path_buf[MAX_URL_LEN + 2];
    if (path_start && path_len > 0) {
        if (path_len >= sizeof(path_buf)) return HTTP_PARSE_BAD_REQUEST;
        memcpy(path_buf, path_start, path_len);
        path_buf[path_len] = '\0';
    } else if (has_authority_from_uri && target_len > 7) {
        const char *p = target_start + 7;
        size_t rem = target_len - 7;
        const char *qmark = memchr(p, '?', rem);
        if (qmark) {
            size_t qlen = (size_t)((target_start + target_len) - qmark);
            if (qlen + 2 >= sizeof(path_buf)) return HTTP_PARSE_BAD_REQUEST;
            path_buf[0] = '/';
            memcpy(path_buf + 1, qmark, qlen);
            path_buf[1 + qlen] = '\0';
        } else {
            memcpy(path_buf, "/", 2);
        }
    } else {
        memcpy(path_buf, "/", 2);
    }

    int has_host_header = 0;
    char host_hdr_host[256];
    char host_hdr_port[16];
    host_hdr_host[0] = '\0';
    memcpy(host_hdr_port, "80", 3);

    int written = snprintf(out_req, out_req_cap, "%s %s HTTP/1.0\r\n",
                           req->method_str, path_buf);
    if (written < 0 || (size_t)written >= out_req_cap) {
        return HTTP_PARSE_INTERNAL_ERROR;
    }
    size_t pos = (size_t)written;

    size_t cur = (size_t)((line_end + 2) - req_buf);
    while (cur < hdr_len) {
        if (cur + 1 < hdr_len && req_buf[cur] == '\r' && req_buf[cur + 1] == '\n') {
            break;
        }
        size_t end = cur;
        while (end + 1 < hdr_len && !(req_buf[end] == '\r' && req_buf[end + 1] == '\n')) {
            end++;
        }
        if (end + 1 >= hdr_len) return HTTP_PARSE_BAD_REQUEST;

        const char *line = req_buf + cur;
        size_t llen = end - cur;
        const char *colon = memchr(line, ':', llen);
        if (!colon || colon == line) return HTTP_PARSE_BAD_REQUEST;

        size_t name_len = (size_t)(colon - line);
        if (!validate_token(line, name_len)) return HTTP_PARSE_BAD_REQUEST;

        const char *val = colon + 1;
        size_t vlen = llen - name_len - 1;
        while (vlen > 0 && (*val == ' ' || *val == '\t')) {
            val++;
            vlen--;
        }
        while (vlen > 0 && (val[vlen - 1] == ' ' || val[vlen - 1] == '\t')) {
            vlen--;
        }
        if (!validate_header_value(val, vlen)) return HTTP_PARSE_BAD_REQUEST;

        if (name_len == 4 && strncasecmp(line, "Host", 4) == 0) {
            if (parse_authority(val, vlen, host_hdr_host, sizeof(host_hdr_host),
                                host_hdr_port, sizeof(host_hdr_port)) != 0) {
                return HTTP_PARSE_BAD_REQUEST;
            }
            has_host_header = 1;
        } else if (name_len == 14 && strncasecmp(line, "Content-Length", 14) == 0) {
            size_t cl = 0;
            if (parse_strict_size(val, vlen, &cl) != 0) {
                return HTTP_PARSE_BAD_REQUEST;
            }
            if (req->has_content_length && req->content_length != cl) {
                return HTTP_PARSE_BAD_REQUEST;
            }
            req->has_content_length = 1;
            req->content_length = cl;
        } else if (name_len == 17 && strncasecmp(line, "Transfer-Encoding", 17) == 0) {
            if (contains_ci(val, vlen, "chunked")) {
                return HTTP_PARSE_UNSUPPORTED_METHOD;
            }
            return HTTP_PARSE_BAD_REQUEST;
        } else if (name_len == 5 && strncasecmp(line, "Range", 5) == 0) {
            req->has_range = 1;
        }

        int skip = 0;
        if ((name_len == 10 && strncasecmp(line, "Connection", 10) == 0) ||
            (name_len == 16 && strncasecmp(line, "Proxy-Connection", 16) == 0) ||
            (name_len == 10 && strncasecmp(line, "Keep-Alive", 10) == 0) ||
            (name_len == 15 && strncasecmp(line, "Accept-Encoding", 15) == 0) ||
            (name_len == 7 && strncasecmp(line, "Upgrade", 7) == 0) ||
            (name_len == 2 && strncasecmp(line, "TE", 2) == 0) ||
            (name_len == 8 && strncasecmp(line, "Trailers", 8) == 0)) {
            skip = 1;
        }

        if (!skip) {
            if (pos + llen + 2 >= out_req_cap) return HTTP_PARSE_INTERNAL_ERROR;
            memcpy(out_req + pos, line, llen);
            pos += llen;
            out_req[pos++] = '\r';
            out_req[pos++] = '\n';
        }

        cur = end + 2;
    }

    if (!has_authority_from_uri) {
        if (!has_host_header) return HTTP_PARSE_BAD_REQUEST;
        snprintf(req->host, sizeof(req->host), "%s", host_hdr_host);
        snprintf(req->port, sizeof(req->port), "%s", host_hdr_port);
    }

    if (!has_host_header) {
        int h = 0;
        if (strcmp(req->port, "80") == 0) {
            h = snprintf(out_req + pos, out_req_cap - pos, "Host: %s\r\n", req->host);
        } else {
            h = snprintf(out_req + pos, out_req_cap - pos, "Host: %s:%s\r\n",
                         req->host, req->port);
        }
        if (h < 0 || pos + (size_t)h >= out_req_cap) return HTTP_PARSE_INTERNAL_ERROR;
        pos += (size_t)h;
    }

    const char *tail = "Connection: close\r\n\r\n";
    size_t tail_len = strlen(tail);
    if (pos + tail_len >= out_req_cap) return HTTP_PARSE_INTERNAL_ERROR;
    memcpy(out_req + pos, tail, tail_len);
    pos += tail_len;

    int url_n = snprintf(req->cache_url, sizeof(req->cache_url),
                         "http://%s:%s%s", req->host, req->port, path_buf);
    if (url_n < 0 || (size_t)url_n >= sizeof(req->cache_url)) {
        return HTTP_PARSE_BAD_REQUEST;
    }

    *out_req_len = pos;
    return HTTP_PARSE_OK;
}

int http_parse_and_build_response(const char *hdr_buf, size_t hdr_len,
                                  HttpResponseMeta *meta,
                                  char *out_hdr, size_t out_hdr_cap,
                                  size_t *out_hdr_len) {
    memset(meta, 0, sizeof(*meta));
    *out_hdr_len = 0;

    if (!hdr_buf || hdr_len < 12 || hdr_len > MAX_RESP_HDR_SIZE) {
        return -1;
    }

    const char *line_end = NULL;
    for (size_t i = 0; i + 1 < hdr_len; i++) {
        if (hdr_buf[i] == '\r' && hdr_buf[i + 1] == '\n') {
            line_end = hdr_buf + i;
            break;
        }
    }
    if (!line_end) return -1;

    size_t first_len = (size_t)(line_end - hdr_buf);
    if (first_len < 12) return -1;
    if (!(memcmp(hdr_buf, "HTTP/1.0 ", 9) == 0 || memcmp(hdr_buf, "HTTP/1.1 ", 9) == 0)) {
        return -1;
    }

    if (!isdigit((unsigned char)hdr_buf[9]) ||
        !isdigit((unsigned char)hdr_buf[10]) ||
        !isdigit((unsigned char)hdr_buf[11])) {
        return -1;
    }

    int code = (hdr_buf[9] - '0') * 100 + (hdr_buf[10] - '0') * 10 + (hdr_buf[11] - '0');
    if (code < 100 || code > 599) return -1;

    const char *reason = "";
    size_t reason_len = 0;
    if (first_len > 12) {
        if (hdr_buf[12] != ' ') return -1;
        reason = hdr_buf + 13;
        reason_len = first_len - 13;
        if (!validate_header_value(reason, reason_len)) return -1;
    }
    meta->status_code = code;

    size_t cur = (size_t)((line_end + 2) - hdr_buf);
    while (cur < hdr_len) {
        if (cur + 1 < hdr_len && hdr_buf[cur] == '\r' && hdr_buf[cur + 1] == '\n') {
            break;
        }
        size_t end = cur;
        while (end + 1 < hdr_len && !(hdr_buf[end] == '\r' && hdr_buf[end + 1] == '\n')) {
            end++;
        }
        if (end + 1 >= hdr_len) return -1;

        const char *line = hdr_buf + cur;
        size_t llen = end - cur;
        const char *colon = memchr(line, ':', llen);
        if (!colon || colon == line) return -1;

        size_t name_len = (size_t)(colon - line);
        if (!validate_token(line, name_len)) return -1;

        const char *val = colon + 1;
        size_t vlen = llen - name_len - 1;
        while (vlen > 0 && (*val == ' ' || *val == '\t')) {
            val++;
            vlen--;
        }
        while (vlen > 0 && (val[vlen - 1] == ' ' || val[vlen - 1] == '\t')) {
            vlen--;
        }
        if (!validate_header_value(val, vlen)) return -1;

        if (name_len == 14 && strncasecmp(line, "Content-Length", 14) == 0) {
            size_t cl = 0;
            if (parse_strict_size(val, vlen, &cl) != 0) return -1;
            if (meta->has_content_length && meta->content_length != cl) return -1;
            meta->has_content_length = 1;
            meta->content_length = cl;
        } else if (name_len == 17 && strncasecmp(line, "Transfer-Encoding", 17) == 0) {
            if (contains_ci(val, vlen, "chunked")) {
                meta->is_chunked = 1;
            }
        }

        cur = end + 2;
    }

    if (meta->is_chunked) {
        meta->has_content_length = 0;
        meta->content_length = 0;
    }

    if (code == 204 || code == 304 || (code >= 100 && code < 200)) {
        meta->no_body = 1;
        meta->has_content_length = 1;
        meta->content_length = 0;
        meta->is_chunked = 0;
    }

    int written = snprintf(out_hdr, out_hdr_cap, "HTTP/1.0 %03d%s%.*s\r\n",
                           code,
                           reason_len > 0 ? " " : "",
                           (int)reason_len, reason);
    if (written < 0 || (size_t)written >= out_hdr_cap) return -1;
    size_t pos = (size_t)written;

    cur = (size_t)((line_end + 2) - hdr_buf);
    while (cur < hdr_len) {
        if (cur + 1 < hdr_len && hdr_buf[cur] == '\r' && hdr_buf[cur + 1] == '\n') {
            break;
        }
        size_t end = cur;
        while (end + 1 < hdr_len && !(hdr_buf[end] == '\r' && hdr_buf[end + 1] == '\n')) {
            end++;
        }
        const char *line = hdr_buf + cur;
        size_t llen = end - cur;
        const char *colon = memchr(line, ':', llen);
        size_t name_len = (size_t)(colon - line);

        int skip = 0;
        if ((name_len == 10 && strncasecmp(line, "Connection", 10) == 0) ||
            (name_len == 16 && strncasecmp(line, "Proxy-Connection", 16) == 0) ||
            (name_len == 10 && strncasecmp(line, "Keep-Alive", 10) == 0) ||
            (name_len == 7 && strncasecmp(line, "Upgrade", 7) == 0) ||
            (name_len == 2 && strncasecmp(line, "TE", 2) == 0) ||
            (name_len == 8 && strncasecmp(line, "Trailers", 8) == 0)) {
            skip = 1;
        }
        if (meta->is_chunked &&
            ((name_len == 17 && strncasecmp(line, "Transfer-Encoding", 17) == 0) ||
             (name_len == 14 && strncasecmp(line, "Content-Length", 14) == 0))) {
            skip = 1;
        }

        if (!skip) {
            if (pos + llen + 2 >= out_hdr_cap) return -1;
            memcpy(out_hdr + pos, line, llen);
            pos += llen;
            out_hdr[pos++] = '\r';
            out_hdr[pos++] = '\n';
        }
        cur = end + 2;
    }

    const char *tail = "Connection: close\r\n\r\n";
    size_t tail_len = strlen(tail);
    if (pos + tail_len >= out_hdr_cap) return -1;
    memcpy(out_hdr + pos, tail, tail_len);
    pos += tail_len;

    *out_hdr_len = pos;
    return 0;
}

void chunked_decoder_init(ChunkedDecoder *dec) {
    memset(dec, 0, sizeof(*dec));
    dec->state = CHUNK_STATE_SIZE;
}

int chunked_decoder_feed(ChunkedDecoder *dec,
                         const char *in, size_t in_len,
                         char *out, size_t out_cap,
                         size_t *out_produced) {
    *out_produced = 0;
    size_t i = 0;

    while (i < in_len && dec->state != CHUNK_STATE_DONE && dec->state != CHUNK_STATE_ERROR) {
        if (dec->state == CHUNK_STATE_SIZE) {
            char c = in[i++];
            if (c == '\n') {
                if (dec->line_len == 0 || dec->line_buf[dec->line_len - 1] != '\r') {
                    dec->state = CHUNK_STATE_ERROR;
                    return -1;
                }
                dec->line_buf[dec->line_len - 1] = '\0';
                char *semi = strchr(dec->line_buf, ';');
                if (semi) *semi = '\0';
                char *p = dec->line_buf;
                while (*p == ' ' || *p == '\t') p++;
                if (*p == '\0') {
                    dec->state = CHUNK_STATE_ERROR;
                    return -1;
                }
                errno = 0;
                char *end = NULL;
                unsigned long long sz = strtoull(p, &end, 16);
                while (*end == ' ' || *end == '\t') end++;
                if (errno != 0 || *end != '\0') {
                    dec->state = CHUNK_STATE_ERROR;
                    return -1;
                }
                dec->line_len = 0;
                if (sz == 0) {
                    dec->state = CHUNK_STATE_TRAILER;
                    dec->trailer_crlf_state = 2;
                } else {
                    dec->remaining = (size_t)sz;
                    dec->state = CHUNK_STATE_DATA;
                }
            } else {
                if (dec->line_len + 1 >= sizeof(dec->line_buf)) {
                    dec->state = CHUNK_STATE_ERROR;
                    return -1;
                }
                dec->line_buf[dec->line_len++] = c;
            }
        } else if (dec->state == CHUNK_STATE_DATA) {
            size_t avail = in_len - i;
            size_t take = avail < dec->remaining ? avail : dec->remaining;
            size_t space = out_cap - *out_produced;
            if (take > space) take = space;
            if (take == 0) break;
            memcpy(out + *out_produced, in + i, take);
            *out_produced += take;
            i += take;
            dec->remaining -= take;
            if (dec->remaining == 0) {
                dec->state = CHUNK_STATE_DATA_CR;
            }
        } else if (dec->state == CHUNK_STATE_DATA_CR) {
            if (in[i++] != '\r') {
                dec->state = CHUNK_STATE_ERROR;
                return -1;
            }
            dec->state = CHUNK_STATE_DATA_LF;
        } else if (dec->state == CHUNK_STATE_DATA_LF) {
            if (in[i++] != '\n') {
                dec->state = CHUNK_STATE_ERROR;
                return -1;
            }
            dec->state = CHUNK_STATE_SIZE;
        } else if (dec->state == CHUNK_STATE_TRAILER) {
            char c = in[i++];
            if (dec->trailer_crlf_state == 2) {
                if (c == '\r') {
                    dec->trailer_crlf_state = 3;
                } else {
                    dec->trailer_crlf_state = 0;
                }
            } else if (dec->trailer_crlf_state == 3) {
                if (c == '\n') {
                    dec->state = CHUNK_STATE_DONE;
                } else {
                    dec->state = CHUNK_STATE_ERROR;
                    return -1;
                }
            } else if (dec->trailer_crlf_state == 0) {
                if (c == '\r') dec->trailer_crlf_state = 1;
            } else if (dec->trailer_crlf_state == 1) {
                if (c == '\n') {
                    dec->trailer_crlf_state = 2;
                } else if (c != '\r') {
                    dec->trailer_crlf_state = 0;
                }
            }
        }
    }

    if (dec->state == CHUNK_STATE_ERROR) return -1;
    if (dec->state == CHUNK_STATE_DONE) return 1;
    return 0;
}
