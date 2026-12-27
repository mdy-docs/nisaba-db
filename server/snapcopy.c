/* snapcopy.c -- see snapcopy.h. */
#include "snapcopy.h"

#include <stdlib.h>
#include <string.h>

#include "bjfile.h"

#if defined(__EMSCRIPTEN__) || defined(__wasi__)
#define SC_THREADS 0
#else
#define SC_THREADS 1
#include <pthread.h>
#endif

#define SC_CHUNK (256u * 1024u)

typedef struct {
    bj_io    src;
    int      has_src;
    uint8_t *bytes;             /* instead of a source */
    uint64_t size;
    char    *dst;
    uint32_t dst_len;
    uint32_t crc;
} sc_file;

struct snapcopy {
    bj_ns   *ns;
    sc_file *f;
    uint32_t n, cap;
    /* Where the copy has got to: the worker's alone once it has started. */
    uint32_t at;
    uint64_t off;
    bj_io    out;
    int      out_open;
    uint8_t *buf;
#if SC_THREADS
    pthread_t       tid;
    pthread_mutex_t m;          /* guards the three below */
#endif
    int      started;
    int      stop, done, rc;
};

static void lock(const snapcopy *c) {
#if SC_THREADS
    pthread_mutex_lock(&((snapcopy *)c)->m);
#else
    (void)c;
#endif
}
static void unlock(const snapcopy *c) {
#if SC_THREADS
    pthread_mutex_unlock(&((snapcopy *)c)->m);
#else
    (void)c;
#endif
}

snapcopy *sc_new(bj_ns *ns) {
    snapcopy *c = (snapcopy *)calloc(1, sizeof *c);
    if (!c) return NULL;
    c->ns = ns;
#if SC_THREADS
    if (pthread_mutex_init(&c->m, NULL)) { free(c); return NULL; }
#endif
    return c;
}

static sc_file *slot(snapcopy *c, const char *dst, uint32_t dst_len) {
    if (c->started) return NULL;
    if (c->n == c->cap) {
        uint32_t cap = c->cap ? c->cap * 2 : 16;
        sc_file *f = (sc_file *)realloc(c->f, cap * sizeof *f);
        if (!f) return NULL;
        c->f = f;
        c->cap = cap;
    }
    sc_file *f = &c->f[c->n];
    memset(f, 0, sizeof *f);
    f->dst = (char *)malloc(dst_len ? dst_len : 1);
    if (!f->dst) return NULL;
    memcpy(f->dst, dst, dst_len);
    f->dst_len = dst_len;
    c->n++;
    return f;
}

int sc_add(snapcopy *c, bj_io *src, uint64_t size, const char *dst, uint32_t dst_len) {
    sc_file *f = slot(c, dst, dst_len);
    if (!f) {
        if (src->close) src->close(src->ctx);
        return BJ_ERR_OOM;
    }
    f->src = *src;
    f->has_src = 1;
    f->size = size;
    return BJ_OK;
}

int sc_add_bytes(snapcopy *c, const uint8_t *bytes, uint32_t len,
                 const char *dst, uint32_t dst_len) {
    uint8_t *own = (uint8_t *)malloc(len ? len : 1);
    if (!own) return BJ_ERR_OOM;
    if (len) memcpy(own, bytes, len);
    sc_file *f = slot(c, dst, dst_len);
    if (!f) { free(own); return BJ_ERR_OOM; }
    f->bytes = own;
    f->size = len;
    return BJ_OK;
}

/* One chunk, or the end of one file. *more is 0 when there are no more. */
static int copy_some(snapcopy *c, uint64_t *moved, int *more) {
    *moved = 0;
    *more = 0;
    if (c->at >= c->n) return BJ_OK;
    sc_file *f = &c->f[c->at];
    int e = BJ_OK;
    if (!c->buf && !(c->buf = (uint8_t *)malloc(SC_CHUNK))) return BJ_ERR_OOM;
    if (!c->out_open) {
        e = c->ns->open(c->ns->ctx, f->dst, f->dst_len, BJ_NS_CREATE | BJ_NS_TRUNC, &c->out);
        if (e) return e;
        c->out_open = 1;
        c->off = 0;
    }
    if (c->off < f->size) {
        uint32_t want = f->size - c->off > SC_CHUNK ? SC_CHUNK : (uint32_t)(f->size - c->off);
        const uint8_t *from = f->has_src ? c->buf : f->bytes + c->off;
        if (f->has_src) {
            int64_t got = f->src.read(f->src.ctx, c->off, c->buf, want);
            if (got < 0) return (int)got;
            if (got != (int64_t)want) return BJ_ERR_EOF;
        }
        f->crc = bjfile_crc32(f->crc, from, want);
        e = c->out.write(c->out.ctx, c->off, from, want);
        if (e) return e;
        c->off += want;
        *moved = want;
    }
    if (c->off >= f->size) {
        /* Durable before anything depends on it: a generation file still
         * in a buffer is a snapshot the next crash does not have. */
        if (c->out.sync) e = c->out.sync(c->out.ctx);
        if (c->out.close) c->out.close(c->out.ctx);
        c->out_open = 0;
        if (e) return e;
        if (f->has_src && f->src.close) f->src.close(f->src.ctx);
        f->has_src = 0;
        c->at++;
    }
    *more = c->at < c->n;
    return BJ_OK;
}

static int stopping(const snapcopy *c) {
    lock(c);
    int s = c->stop;
    unlock(c);
    return s;
}

static void run(snapcopy *c, uint64_t budget) {
    int more = 1, e = BJ_OK;
    for (uint64_t spent = 0; more && !e && spent < budget; ) {
        if (stopping(c)) { e = BJ_ERR_STATE; break; }
        uint64_t moved;
        e = copy_some(c, &moved, &more);
        spent += moved ? moved : 4096;      /* an empty file costs a sync */
    }
    if (more && !e) return;
    lock(c);
    c->rc = e;
    c->done = 1;
    unlock(c);
}

#if SC_THREADS
static void *worker(void *ctx) {
    run((snapcopy *)ctx, UINT64_MAX);
    return NULL;
}
#endif

int sc_start(snapcopy *c) {
    if (c->started) return BJ_ERR_STATE;
#if SC_THREADS
    if (pthread_create(&c->tid, NULL, worker, c)) return BJ_ERR_STATE;
#endif
    c->started = 1;
    return BJ_OK;
}

int sc_threaded(const snapcopy *c) { (void)c; return SC_THREADS; }

void sc_step(snapcopy *c, uint64_t budget) {
#if SC_THREADS
    (void)c; (void)budget;
#else
    if (c->started && !c->done) run(c, budget);
#endif
}

int sc_done(const snapcopy *c, int *rc) {
    lock(c);
    int d = c->done;
    if (d) *rc = c->rc;
    unlock(c);
    return d;
}

uint32_t sc_count(const snapcopy *c) { return c->n; }
const char *sc_name(const snapcopy *c, uint32_t i, uint32_t *len) {
    *len = c->f[i].dst_len;
    return c->f[i].dst;
}
uint64_t sc_size(const snapcopy *c, uint32_t i) { return c->f[i].size; }
uint32_t sc_crc(const snapcopy *c, uint32_t i)  { return c->f[i].crc; }

void sc_cancel(snapcopy *c) {
    lock(c);
    c->stop = 1;
    unlock(c);
}

void sc_free(snapcopy *c) {
    if (!c) return;
    sc_cancel(c);
#if SC_THREADS
    if (c->started) pthread_join(c->tid, NULL);
    pthread_mutex_destroy(&c->m);
#endif
    if (c->out_open && c->out.close) c->out.close(c->out.ctx);
    for (uint32_t i = 0; i < c->n; i++) {
        if (c->f[i].has_src && c->f[i].src.close) c->f[i].src.close(c->f[i].src.ctx);
        free(c->f[i].bytes);
        free(c->f[i].dst);
    }
    free(c->f);
    free(c->buf);
    free(c);
}
