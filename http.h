#ifndef HTTP_H
#define HTTP_H

#include <stddef.h>

#define MAX_REQ_HDR_SIZE 16384
#define MAX_RESP_HDR_SIZE 65536
#define MAX_URL_LEN 4096

typedef enum {
    HTTP_METHOD_GET = 0,
    HTTP_METHOD_PUT,
    HTTP_METHOD_POST,
    HTTP_METHOD_DELETE
} HttpMethod;

typedef enum {
    HTTP_PARSE_OK = 0,
    HTTP_PARSE_BAD_REQUEST = -1,
    HTTP_PARSE_UNSUPPORTED_METHOD = -2,
    HTTP_PARSE_INTERNAL_ERROR = -3
} HttpParseResult;

typedef struct {
    HttpMethod method;
    char method_str[16];
    char cache_url[MAX_URL_LEN + 512];
    char host[256];
    char port[16];
    int has_range;
    int has_content_length;
    size_t content_length;
} HttpRequest;

typedef struct {
    int status_code;
    int has_content_length;
    size_t content_length;
    int is_chunked;
    int no_body;
} HttpResponseMeta;

typedef enum {
    CHUNK_STATE_SIZE = 0,
    CHUNK_STATE_DATA,
    CHUNK_STATE_DATA_CR,
    CHUNK_STATE_DATA_LF,
    CHUNK_STATE_TRAILER,
    CHUNK_STATE_DONE,
    CHUNK_STATE_ERROR
} ChunkDecodeState;

typedef struct {
    ChunkDecodeState state;
    size_t remaining;
    char line_buf[64];
    size_t line_len;
    int trailer_crlf_state;
} ChunkedDecoder;

size_t http_find_header_end(const char *buf, size_t len);

HttpParseResult http_parse_and_build_request(const char *req_buf, size_t hdr_len,
                                             HttpRequest *req,
                                             char *out_req, size_t out_req_cap,
                                             size_t *out_req_len);

int http_parse_and_build_response(const char *hdr_buf, size_t hdr_len,
                                  HttpResponseMeta *meta,
                                  char *out_hdr, size_t out_hdr_cap,
                                  size_t *out_hdr_len);

void chunked_decoder_init(ChunkedDecoder *dec);
int chunked_decoder_feed(ChunkedDecoder *dec,
                         const char *in, size_t in_len,
                         char *out, size_t out_cap,
                         size_t *out_produced);

#endif
