/* ABI boundary for Valkey 9.0.7 bundled libvalkey (BSD-3-Clause), commit
 * fe8d406c0b5a64ec897f6455e4de684629883764. All layout access is compiled
 * against that checkout's headers; commands and RDMA are upstream code. */
#define _POSIX_C_SOURCE 200809L
#include <valkey/valkey.h>
#include <valkey/rdma.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/time.h>
#include <errno.h>
#include <string.h>
#include <time.h>

/* Called only by the optional, pinned-source diagnostic hook.  The pointer is
 * thread-local because a context is used by one blocking worker at a time. */
struct kv_cq_sample {
    uint64_t poll_wait_ns, poll_calls, cq_poll_ns, cq_poll_calls;
    uint64_t wake_to_cq_ns, wake_to_cq_samples, completions, clock_failures;
};
static _Thread_local struct kv_cq_sample *kv_cq_current;
static _Thread_local uint64_t kv_poll_start, kv_cq_start, kv_cq_wake;
static uint64_t kv_clock_ns(void) {
    struct timespec ts;
    int saved_errno = errno;
    int result = clock_gettime(CLOCK_MONOTONIC, &ts);
    errno = saved_errno;
    if (result != 0) {
        if (kv_cq_current) kv_cq_current->clock_failures++;
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}
void kv_cq_sample_begin(struct kv_cq_sample *sample) {
    kv_cq_current = sample;
    kv_poll_start = kv_cq_start = kv_cq_wake = 0;
}
void kv_cq_sample_end(void) { kv_cq_current = NULL; }
void kv_diag_poll_begin(void) {
    if (kv_cq_current) kv_poll_start = kv_clock_ns();
}
void kv_diag_poll_end(int cq_ready) {
    if (!kv_cq_current) return;
    uint64_t now = kv_clock_ns();
    if (now && kv_poll_start) kv_cq_current->poll_wait_ns += now - kv_poll_start;
    kv_cq_current->poll_calls++;
    kv_cq_wake = cq_ready ? now : 0;
}
void kv_diag_cq_poll_begin(void) {
    if (!kv_cq_current) return;
    uint64_t now = kv_clock_ns();
    if (kv_cq_wake && now) {
        kv_cq_current->wake_to_cq_ns += now - kv_cq_wake;
        kv_cq_current->wake_to_cq_samples++;
        kv_cq_wake = 0;
    }
    kv_cq_start = now;
}
void kv_diag_cq_poll_end(int result) {
    if (!kv_cq_current) return;
    uint64_t now = kv_clock_ns();
    if (now && kv_cq_start) kv_cq_current->cq_poll_ns += now - kv_cq_start;
    kv_cq_current->cq_poll_calls++;
    if (result > 0) kv_cq_current->completions += (uint64_t)result;
}

/* Capture errno before Rust or another library call can overwrite it. The two
 * RDMA IO strings are emitted specifically on upstream poll/deadline expiry. */
static int kv_timed_out(const valkeyContext *c, int rdma, int saved_errno) {
    if (!c) return 0;
    if (c->err == VALKEY_ERR_TIMEOUT) return 1;
    if (c->err != VALKEY_ERR_IO) return 0;
    return saved_errno == ETIMEDOUT ||
           (rdma && (!strcmp(c->errstr, "RDMA: IO timeout") ||
                     !strcmp(c->errstr, "Resource temporarily unavailable")));
}

int kv_rdma_init(void) { return valkeyInitiateRdma(); }
valkeyContext *kv_rdma_connect(const char *host, int port, uint64_t ms, int rdma, int *timed_out) {
    struct timeval tv = { (long)(ms / 1000), (long)((ms % 1000) * 1000) };
    valkeyOptions opts = {0};
    if (rdma) { VALKEY_OPTIONS_SET_RDMA(&opts, host, port); }
    else { VALKEY_OPTIONS_SET_TCP(&opts, host, port); }
    opts.connect_timeout = &tv;
    opts.command_timeout = &tv;
    errno = 0;
    valkeyContext *c = valkeyConnectWithOptions(&opts);
    int saved_errno = errno;
    *timed_out = kv_timed_out(c, rdma, saved_errno);
    return c;
}
int kv_context_error(const valkeyContext *c) { return c ? c->err : -1; }
const char *kv_context_error_string(const valkeyContext *c) { return c ? c->errstr : "libvalkey allocation failed"; }
void kv_context_free(valkeyContext *c) { if (c) valkeyFree(c); }
int kv_append(valkeyContext *c, int n, const char **args, const size_t *lengths, int rdma, int *timed_out) {
    errno = 0;
    int result = valkeyAppendCommandArgv(c, n, args, lengths);
    int saved_errno = errno;
    *timed_out = result != VALKEY_OK && kv_timed_out(c, rdma, saved_errno);
    return result;
}
static int kv_set_deadline_timeout(valkeyContext *c, int64_t deadline_ns, int *timed_out) {
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) return VALKEY_ERR;
    int64_t remaining = deadline_ns - ((int64_t)now.tv_sec * 1000000000 + now.tv_nsec);
    if (remaining <= 0) { *timed_out = 1; return VALKEY_ERR; }
    uint64_t ms = (uint64_t)(remaining + 999999) / 1000000;
    struct timeval tv = { (long)(ms / 1000), (long)((ms % 1000) * 1000) };
    return valkeySetTimeout(c, tv);
}
int kv_set_timeout(valkeyContext *c, uint64_t ms) {
    struct timeval tv = { (long)(ms / 1000), (long)((ms % 1000) * 1000) };
    return valkeySetTimeout(c, tv);
}
/* Put every appended command on the wire, so that a caller can send to several
 * servers before it waits for the first reply. */
int kv_flush(valkeyContext *c, int rdma, uint64_t remaining_ms, int *timed_out) {
    struct timespec now;
    int done = 0;
    *timed_out = 0;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) return VALKEY_ERR;
    int64_t deadline = (int64_t)now.tv_sec * 1000000000 + now.tv_nsec + (int64_t)remaining_ms * 1000000;
    do {
        if (kv_set_deadline_timeout(c, deadline, timed_out) != VALKEY_OK) goto error;
        errno = 0;
        if (valkeyBufferWrite(c, &done) != VALKEY_OK) goto error;
    } while (!done);
    return VALKEY_OK;
error:
    if (!*timed_out) *timed_out = kv_timed_out(c, rdma, errno);
    return VALKEY_ERR;
}
/* valkeyGetReply resets its timeout on every buffer read. Use the same public
 * upstream buffer/parser APIs with a shrinking timeout to bound slow replies. */
valkeyReply *kv_get_reply(valkeyContext *c, int rdma, uint64_t remaining_ms, int *timed_out) {
    struct timespec now;
    void *reply = NULL;
    int done = 0;
    *timed_out = 0;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) return NULL;
    int64_t deadline = (int64_t)now.tv_sec * 1000000000 + now.tv_nsec + (int64_t)remaining_ms * 1000000;
    if (valkeyGetReplyFromReader(c, &reply) != VALKEY_OK) goto error;
    if (reply) return reply;
    do {
        if (kv_set_deadline_timeout(c, deadline, timed_out) != VALKEY_OK) goto error;
        errno = 0;
        if (valkeyBufferWrite(c, &done) != VALKEY_OK) {
            if (!rdma && c->err == VALKEY_ERR_IO && (errno == EAGAIN || errno == EWOULDBLOCK)) *timed_out = 1;
            goto error;
        }
    } while (!done);
    do {
        if (kv_set_deadline_timeout(c, deadline, timed_out) != VALKEY_OK) goto error;
        errno = 0;
        if (valkeyBufferRead(c) != VALKEY_OK) {
            if (!rdma && c->err == VALKEY_ERR_IO && (errno == EAGAIN || errno == EWOULDBLOCK)) *timed_out = 1;
            goto error;
        }
        if (valkeyGetReplyFromReader(c, &reply) != VALKEY_OK) goto error;
    } while (!reply);
    return reply;
error:
    if (!*timed_out) *timed_out = kv_timed_out(c, rdma, errno);
    return NULL;
}
void kv_reply_free(valkeyReply *r) { if (r) freeReplyObject(r); }
int kv_reply_type(const valkeyReply *r) { return r->type; }
const char *kv_reply_data(const valkeyReply *r) { return r->str; }
size_t kv_reply_len(const valkeyReply *r) { return r->len; }
long long kv_reply_integer(const valkeyReply *r) { return r->integer; }
size_t kv_reply_count(const valkeyReply *r) { return r->elements; }
const valkeyReply *kv_reply_element(const valkeyReply *r, size_t i) { return i < r->elements ? r->element[i] : NULL; }
int kv_reply_string(void) { return VALKEY_REPLY_STRING; }
int kv_reply_array(void) { return VALKEY_REPLY_ARRAY; }
int kv_reply_integer_type(void) { return VALKEY_REPLY_INTEGER; }
int kv_reply_nil(void) { return VALKEY_REPLY_NIL; }
int kv_reply_status(void) { return VALKEY_REPLY_STATUS; }
int kv_reply_error(void) { return VALKEY_REPLY_ERROR; }
