/* snapcopy.c -- see snapcopy.h. */
#include "snapcopy.h"

#include <stdlib.h>
#include <string.h>

#include "bjcursor.h"
#include "bjfile.h"

#if defined(SC_NO_THREADS) || defined(__EMSCRIPTEN__) || defined(__wasi__)
#define SC_THREADS 0
#else
#define SC_THREADS 1
#include <pthread.h>
#endif

#ifndef SC_CHUNK
#define SC_CHUNK (256u * 1024u)
#endif
/* How much of each end of a trusted base is compared. The last thing in it
 * is a commit, which says where everything before it is. */
#ifndef SC_WINDOW
#define SC_WINDOW (64u * 1024u)
#endif

typedef struct {
    bj_io    src;
    int      has_src;
    uint8_t *bytes;             /* instead of a source */
    uint64_t size;
    char    *dst;
    uint32_t dst_len;
    uint32_t crc;
    char    *base;              /* the last snapshot's copy, or NULL */
    uint32_t base_len;
    uint64_t base_size;
    uint32_t base_crc;
    int      trusted;
    int      shared;            /* dst IS the base, under another name */
} sc_file;

enum { STARTING, CHECKING, COPYING };

struct snapcopy {
    bj_ns   *ns;
    sc_link  link;
    sc_file *f;
    uint32_t n, cap;
    /* Where the copy has got to: the worker's alone once it has started. */
    uint32_t at;
    uint64_t off;
    int      phase;
    bj_io    out;               /* the base, while that is what is written to */
    int      out_open;
    int      dirty;             /* something in it to make durable */
    uint8_t *buf;               /* two chunks: the source's, and the base's */
    uint64_t written;
#if SC_THREADS
    pthread_t       tid;
    int             joined;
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

snapcopy *sc_new(bj_ns *ns, sc_link link) {
    snapcopy *c = (snapcopy *)calloc(1, sizeof *c);
    if (!c) return NULL;
    c->ns = ns;
    c->link = link;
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

int sc_add(snapcopy *c, bj_io *src, uint64_t size, const char *dst, uint32_t dst_len,
           const sc_base *base) {
    sc_file *f = slot(c, dst, dst_len);
    if (!f) {
        if (src->close) src->close(src->ctx);
        return BJ_ERR_OOM;
    }
    f->src = *src;
    f->has_src = 1;
    f->size = size;
    if (base && (f->base = (char *)malloc(base->name_len ? base->name_len : 1))) {
        memcpy(f->base, base->name, base->name_len);
        f->base_len = base->name_len;
        f->base_size = base->size;
        f->base_crc = base->crc;
        f->trusted = base->trusted;
    }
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

/* ---- one file, a chunk at a time ---------------------------------------- */

static void shut(bj_io *io, int *open) {
    if (*open && io->close) io->close(io->ctx);
    *open = 0;
}

/* Nothing to share: all of it, into a file of its own. */
static int begin_whole(snapcopy *c, sc_file *f) {
    shut(&c->out, &c->out_open);
    int e = c->ns->open(c->ns->ctx, f->dst, f->dst_len, BJ_NS_CREATE | BJ_NS_TRUNC, &c->out);
    if (e) return e;
    c->out_open = 1;
    c->phase = COPYING;
    c->off = 0;
    c->dirty = 1;       /* an empty file is still one to make durable */
    f->crc = 0;
    return BJ_OK;
}

static int begin(snapcopy *c, sc_file *f) {
    if (c->link && f->base && f->base_size && f->base_size <= f->size &&
        c->ns->open(c->ns->ctx, f->base, f->base_len, 0, &c->out) == BJ_OK) {
        c->out_open = 1;
        if (c->out.truncate && c->out.size(c->out.ctx) >= f->base_size) {
            c->phase = CHECKING;
            c->off = 0;
            f->crc = 0;
            return BJ_OK;
        }
    }
    return begin_whole(c, f);
}

/* The base is what the source begins with. Share it, and go on from its end. */
static int share(snapcopy *c, sc_file *f) {
    if (c->link(c->ns, f->base, f->base_len, f->dst, f->dst_len)) return begin_whole(c, f);
    f->shared = 1;
    f->crc = f->base_crc;
    c->phase = COPYING;
    c->off = f->base_size;
    c->dirty = f->size > f->base_size;
    if (c->out.size(c->out.ctx) > f->base_size) {
        c->dirty = 1;
        return sc_trim(&c->out, f->base_size);
    }
    return BJ_OK;
}

static int check_some(snapcopy *c, sc_file *f, uint64_t *moved) {
    if (f->trusted && c->off == SC_WINDOW && f->base_size > 2 * (uint64_t)SC_WINDOW)
        c->off = f->base_size - SC_WINDOW;
    uint64_t left = f->base_size - c->off;
    uint32_t most = f->trusted && SC_WINDOW < SC_CHUNK ? SC_WINDOW : SC_CHUNK;
    uint32_t want = left > most ? most : (uint32_t)left;
    int64_t got = f->src.read(f->src.ctx, c->off, c->buf, want);
    if (got < 0) return (int)got;
    if (got != (int64_t)want) return BJ_ERR_EOF;
    /* A base that cannot be read is one more reason not to lean on it. */
    if (c->out.read(c->out.ctx, c->off, c->buf + SC_CHUNK, want) != (int64_t)want ||
        memcmp(c->buf, c->buf + SC_CHUNK, want) != 0) return begin_whole(c, f);
    if (!f->trusted) f->crc = bjfile_crc32(f->crc, c->buf, want);
    c->off += want;
    *moved = want;
    if (c->off < f->base_size) return BJ_OK;
    return f->trusted || f->crc == f->base_crc ? share(c, f) : begin_whole(c, f);
}

/* One chunk, or the end of one file. *more is 0 when there are no more. */
static int copy_some(snapcopy *c, uint64_t *moved, int *more) {
    *moved = 0;
    *more = 0;
    if (c->at >= c->n) return BJ_OK;
    sc_file *f = &c->f[c->at];
    int e = BJ_OK;
    *more = 1;
    if (!c->buf && !(c->buf = (uint8_t *)malloc(2 * (size_t)SC_CHUNK))) return BJ_ERR_OOM;
    if (c->phase == STARTING && (e = begin(c, f))) return e;
    if (c->phase == CHECKING) return check_some(c, f, moved);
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
        c->written += want;
        *moved = want;
    }
    if (c->off >= f->size) {
        /* Durable before anything depends on it: a generation file still
         * in a buffer is a snapshot the next crash does not have. One that
         * was shared and not added to has been durable all along. */
        if (c->dirty && c->out.sync) e = c->out.sync(c->out.ctx);
        shut(&c->out, &c->out_open);
        if (e) return e;
        if (f->has_src && f->src.close) f->src.close(f->src.ctx);
        f->has_src = 0;
        c->phase = STARTING;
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
uint64_t sc_written(const snapcopy *c)          { return c->written; }

void sc_cancel(snapcopy *c) {
    lock(c);
    c->stop = 1;
    unlock(c);
}

/* Stop the worker, and be the only one who touches any of it. */
static void halt(snapcopy *c) {
    sc_cancel(c);
#if SC_THREADS
    if (c->started && !c->joined) pthread_join(c->tid, NULL);
    c->joined = 1;
#endif
    shut(&c->out, &c->out_open);
}

void sc_abandon(snapcopy *c) {
    if (!c) return;
    halt(c);
    for (uint32_t i = 0; i < c->n; i++) {
        const sc_file *f = &c->f[i];
        bj_io io;
        if (f->shared && c->ns->open(c->ns->ctx, f->dst, f->dst_len, 0, &io) == BJ_OK) {
            /* Best-effort: what is missed is cut back at the next copy, or
             * the next start. */
            (void)sc_trim(&io, f->base_size);
            if (io.close) io.close(io.ctx);
        }
        c->ns->remove(c->ns->ctx, f->dst, f->dst_len);
    }
}

void sc_free(snapcopy *c) {
    if (!c) return;
    halt(c);
#if SC_THREADS
    pthread_mutex_destroy(&c->m);
#endif
    for (uint32_t i = 0; i < c->n; i++) {
        if (c->f[i].has_src && c->f[i].src.close) c->f[i].src.close(c->f[i].src.ctx);
        free(c->f[i].bytes);
        free(c->f[i].base);
        free(c->f[i].dst);
    }
    free(c->f);
    free(c->buf);
    free(c);
}

/* ---- what a copy that never finished leaves ----------------------------- */

int64_t sc_manifest_sizes(const uint8_t *manifest, uint32_t len, uint64_t *sizes, uint32_t cap) {
    const uint8_t *files; size_t flen; int found = 0;
    if (obj_get_field(manifest, len, (const uint8_t *)"files", 5, &files, &flen, &found) || !found)
        return BJ_ERR_STATE;
    cur c = { files, flen, 0 };
    uint32_t n = 0;
    if (array_begin(&c, &n)) return BJ_ERR_STATE;
    for (uint32_t i = 0; i < n && i < cap; i++) {
        size_t start = c.pos;
        const uint8_t *v; size_t vlen;
        if (skip_value(&c) ||
            obj_get_field(c.d + start, c.pos - start, (const uint8_t *)"size", 4, &v, &vlen, &found) ||
            !found) return BJ_ERR_STATE;
        cur vc = { v, vlen, 0 };
        if (read_u64(&vc, &sizes[i])) return BJ_ERR_STATE;
    }
    return n;
}

int sc_trim(bj_io *io, uint64_t size) {
    if (io->size(io->ctx) <= size) return BJ_OK;
    return io->truncate ? io->truncate(io->ctx, size) : BJ_ERR_STATE;
}
