/*
 * raft_sim.c — a randomised, replayable simulator for the C Raft node.
 *
 *     ./build/build-native.sh --sim [count] [first-seed]
 *     ./build/build-native.sh --sim-seed <seed>      replay one, with a trace
 *
 * main.c's Raft tests each play out ONE schedule somebody thought of. This
 * plays schedules nobody thought of: a seed picks a cluster, a set of
 * faults and a workload, and everything that follows -- every delay, every
 * crash, every torn write -- is drawn from it. There is no clock, socket
 * or thread here, so a seed that fails once fails every time.
 *
 * WHAT IS REAL: raft_node.c and everything under it, entrylog.c,
 * snapstore.c. The code that ships.
 *
 * WHAT IS SIMULATED: the network, the disks, the clocks, the state machine
 * -- and the HOST, server/replica.c's half of the contract, re-stated
 * below as host_*. That last one is the caveat to keep in mind: a rule
 * changed there has to be changed here, and a bug in the parts not
 * restated (sockets, the writer thread, sessions) is out of reach.
 *
 * WHAT IS CHECKED, after every step:
 *
 *   - one leader per term;
 *   - a new leader holds every entry committed in an earlier term;
 *   - an index, once committed, never holds anything else, anywhere;
 *   - an acknowledged write is the one committed at its index;
 *   - a write reported lost is never committed, before or after;
 *   - a confirmed read reflects every write acknowledged before it began;
 *   - a member's state is what the committed log says it should be, also
 *     after a crash, a restore or an install;
 *   - no call the host would halt on, and a member can always reboot.
 *
 * And at the end, with the faults switched off: the cluster elects one
 * leader, takes a write, and every member agrees on the log and on who
 * the members are. Safety alone is easy -- a cluster that does nothing is
 * perfectly safe.
 *
 * WHAT IS NOT: a member whose disk is emptied (rn_hold_vote_while_blank),
 * corruption of bytes already synced, and disk errors that do not kill the
 * process.
 */
#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bjcursor.h"
#include "bjfile.h"
#include "bjns.h"
#include "dbuf.h"
#include "entrylog.h"
#include "raft_core.h"
#include "raft_msg.h"
#include "raft_node.h"
#include "snapstore.h"

/* The copier the server runs, in slices and with small ones, so that a crash
 * finds its way between any two of its writes. */
#define SC_NO_THREADS 1
#define SC_CHUNK 64u
#define SC_WINDOW 48u
#include "../../server/snapcopy.c"

#define MAX_NODES 9
#define WAL_NAME  "wal.bj"
#define LIVE_NAME "live.bj"
#define JOINED_NAME "joined.bj"
#define AUX_NAME  "aux.bj"      /* always empty: a file with no chunks */

/* ---- randomness --------------------------------------------------------- */

typedef struct { uint64_t s; } rng;

static uint64_t rng_next(rng *r) {           /* splitmix64 */
    uint64_t z = (r->s += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}
/* [lo, hi] */
static int64_t rng_in(rng *r, int64_t lo, int64_t hi) {
    return lo + (int64_t)(rng_next(r) % (uint64_t)(hi - lo + 1));
}
static double rng_01(rng *r) { return (double)(rng_next(r) >> 11) / 9007199254740992.0; }
static int rng_hit(rng *r, double p) { return rng_01(r) < p; }

static uint64_t mix(uint64_t h, const void *p, size_t n) {
    const uint8_t *b = (const uint8_t *)p;
    for (size_t i = 0; i < n; i++) h = (h ^ b[i]) * 0x100000001B3ULL;
    return h ^ (h >> 29);
}

/* ---- a disk that can lose what was not synced --------------------------- */

/*
 * Every file is two images: what a reader sees, and what a power cut
 * leaves. A write lands in the first and is queued; sync moves the queue
 * to the second. A crash keeps some prefix of the queue, and may tear the
 * write after it.
 *
 * `fuse` kills the disk after so many more mutating calls, which is how a
 * crash lands INSIDE an operation -- between a snapshot's manifest and its
 * log, or halfway through an adoption -- and not only between two.
 */
typedef struct { int trunc; uint64_t off; dbuf bytes; } dop;

/* The file, and a name it goes by: one file may have two. */
typedef struct {
    dbuf     seen, kept;
    dop     *ops;
    size_t   nops, cap;
    int      names;
    uint64_t serial;        /* never used again, as an inode number is     */
} snode;

typedef struct sfile {
    struct sdisk *disk;
    char     name[64];
    snode   *node;
    int      durable;       /* the directory entry survives a crash        */
    int      removed;       /* unlinked, and not yet known to be durable   */
} sfile;

typedef struct sdisk {
    sfile  **files;
    size_t   n, cap;
    uint64_t serial;
    long     fuse;          /* -1: not lit                                 */
    int      dead;
} sdisk;

static void die_oom(void) { fputs("raft_sim: out of memory\n", stderr); exit(2); }
static void put(dbuf *b, const void *p, size_t n) {
    if (dbuf_put(b, (const uint8_t *)p, n)) die_oom();
}

static void image_write(dbuf *d, uint64_t off, const uint8_t *p, size_t n) {
    if (off + n > d->len) {
        size_t grow = (size_t)(off + n) - d->len;
        if (dbuf_ensure(d, grow)) die_oom();
        memset(d->data + d->len, 0, grow);
        d->len += grow;
    }
    if (n) memcpy(d->data + off, p, n);
}
static void image_apply(dbuf *d, const dop *o, size_t limit) {
    if (o->trunc) { if (o->off < d->len) d->len = (size_t)o->off; return; }
    image_write(d, o->off, o->bytes.data, o->bytes.len < limit ? o->bytes.len : limit);
}
static void ops_clear(sfile *f) {
    for (size_t i = 0; i < f->node->nops; i++) dbuf_free(&f->node->ops[i].bytes);
    f->node->nops = 0;
}

/* Charge one mutating call. 0 if the disk is dead, or just died of it. */
static int disk_spend(sdisk *d) {
    if (d->dead) return 0;
    if (d->fuse > 0 && --d->fuse == 0) { d->dead = 1; return 0; }
    return 1;
}

static dop *op_new(sfile *f) {
    if (f->node->nops == f->node->cap) {
        size_t nc = f->node->cap ? f->node->cap * 2 : 8;
        dop *no = (dop *)realloc(f->node->ops, nc * sizeof *no);
        if (!no) die_oom();
        f->node->ops = no;
        f->node->cap = nc;
    }
    dop *o = &f->node->ops[f->node->nops++];
    memset(o, 0, sizeof *o);
    return o;
}

static uint64_t sf_size(void *ctx) { return ((sfile *)ctx)->node->seen.len; }
static int64_t sf_read(void *ctx, uint64_t off, uint8_t *buf, uint32_t len) {
    const dbuf *d = &((sfile *)ctx)->node->seen;
    if (off >= d->len) return 0;
    uint64_t n = d->len - off;
    if (n > len) n = len;
    memcpy(buf, d->data + off, (size_t)n);
    return (int64_t)n;
}
static int32_t sf_write(void *ctx, uint64_t off, const uint8_t *buf, uint32_t len) {
    sfile *f = (sfile *)ctx;
    if (f->disk->dead) return BJ_ERR_STATE;
    int alive = disk_spend(f->disk);
    /* The write the machine died during is queued too: it may have torn. */
    dop *o = op_new(f);
    o->off = off;
    put(&o->bytes, buf, len);
    if (!alive) return BJ_ERR_STATE;
    image_write(&f->node->seen, off, buf, len);
    return BJ_OK;
}
static int32_t sf_truncate(void *ctx, uint64_t len) {
    sfile *f = (sfile *)ctx;
    if (!disk_spend(f->disk)) return BJ_ERR_STATE;
    if (len > f->node->seen.len) return BJ_ERR_RANGE;
    dop *o = op_new(f);
    o->trunc = 1;
    o->off = len;
    f->node->seen.len = (size_t)len;
    return BJ_OK;
}
static int32_t sf_sync(void *ctx) {
    sfile *f = (sfile *)ctx;
    if (!disk_spend(f->disk)) return BJ_ERR_STATE;
    for (size_t i = 0; i < f->node->nops; i++) image_apply(&f->node->kept, &f->node->ops[i], (size_t)-1);
    ops_clear(f);
    /* What the filesystems this runs on do: fsync of a new file carries
     * its directory entry with it. POSIX does not promise that. */
    f->durable = 1;
    return BJ_OK;
}
static int32_t sf_close(void *ctx) { (void)ctx; return BJ_OK; }

static sfile *disk_find(sdisk *d, const char *name, size_t len) {
    for (size_t i = 0; i < d->n; i++)
        if (!d->files[i]->removed && strlen(d->files[i]->name) == len &&
            memcmp(d->files[i]->name, name, len) == 0) return d->files[i];
    return NULL;
}
/* A new name, for `node` or for a new file. */
static sfile *disk_name(sdisk *d, const char *name, size_t len, snode *node) {
    if (d->n == d->cap) {
        size_t nc = d->cap ? d->cap * 2 : 16;
        sfile **nf = (sfile **)realloc(d->files, nc * sizeof *nf);
        if (!nf) die_oom();
        d->files = nf;
        d->cap = nc;
    }
    sfile *f = (sfile *)calloc(1, sizeof *f);
    if (f && !node && (node = (snode *)calloc(1, sizeof *node))) node->serial = ++d->serial;
    if (!f || !node) die_oom();
    f->disk = d;
    f->node = node;
    node->names++;
    memcpy(f->name, name, len);
    d->files[d->n++] = f;
    return f;
}
static int32_t ns_open(void *ctx, const char *name, uint32_t len, uint32_t flags, bj_io *out) {
    sdisk *d = (sdisk *)ctx;
    if (d->dead || len >= sizeof d->files[0]->name) return BJ_ERR_STATE;
    sfile *f = disk_find(d, name, len);
    /* server/instns.c's rule: a file with another name is replaced. */
    if (f && (flags & BJ_NS_TRUNC) && f->node->names > 1) {
        if (!disk_spend(d)) return BJ_ERR_STATE;
        f->removed = 1;
        f = NULL;
        flags |= BJ_NS_CREATE;
    }
    if (f && (flags & BJ_NS_EXCL)) return BJ_ERR_STATE;
    if (!f) {
        if (!(flags & BJ_NS_CREATE)) return BJ_ERR_STATE;
        if (!disk_spend(d)) return BJ_ERR_STATE;
        f = disk_name(d, name, len, NULL);
    }
    bj_io io = { .ctx = f, .size = sf_size, .read = sf_read, .write = sf_write,
                 .truncate = sf_truncate, .sync = sf_sync, .close = sf_close };
    if ((flags & BJ_NS_TRUNC) && f->node->seen.len && sf_truncate(f, 0)) return BJ_ERR_STATE;
    *out = io;
    return BJ_OK;
}
static int32_t ns_close(void *ctx, bj_io *io) { (void)ctx; (void)io; return BJ_OK; }
static int32_t ns_remove(void *ctx, const char *name, uint32_t len) {
    sdisk *d = (sdisk *)ctx;
    if (!disk_spend(d)) return BJ_ERR_STATE;
    sfile *f = disk_find(d, name, len);
    if (f) f->removed = 1;      /* open handles keep working, as unlink's do */
    return BJ_OK;
}
/* A new name is durable once its directory is, whoever synced the file. */
static int32_t ns_sync(void *ctx) {
    sdisk *d = (sdisk *)ctx;
    if (!disk_spend(d)) return BJ_ERR_STATE;
    for (size_t i = 0; i < d->n; i++) d->files[i]->durable = 1;
    return BJ_OK;
}
static int disk_link(bj_ns *ns, const char *from, uint32_t from_len, const char *to, uint32_t to_len) {
    sdisk *d = (sdisk *)ns->ctx;
    sfile *f = disk_find(d, from, from_len);
    if (!f || disk_find(d, to, to_len) || !disk_spend(d)) return BJ_ERR_STATE;
    disk_name(d, to, to_len, f->node);
    return BJ_OK;
}
/* Rename over: how the engine's compactions look from here, one file taking
 * another's place whole or not at all. */
static int disk_replace(sdisk *d, const char *from, const char *to) {
    sfile *f = disk_find(d, from, strlen(from)), *old = disk_find(d, to, strlen(to));
    if (!f || !disk_spend(d)) return BJ_ERR_STATE;
    if (old) { old->removed = 1; old->durable = 0; }
    memset(f->name, 0, sizeof f->name);
    memcpy(f->name, to, strlen(to));
    f->durable = 1;
    return BJ_OK;
}
static void file_free(sfile *f) {
    if (--f->node->names == 0) {
        ops_clear(f);
        free(f->node->ops);
        dbuf_free(&f->node->seen);
        dbuf_free(&f->node->kept);
        free(f->node);
    }
    free(f);
}
static void disk_free(sdisk *d) {
    for (size_t i = 0; i < d->n; i++) file_free(d->files[i]);
    free(d->files);
    memset(d, 0, sizeof *d);
}

/* The power goes. `power` 0 is a killed process, which loses nothing the
 * kernel already had. Nothing may hold a handle across this. */
static void disk_crash(sdisk *d, rng *r, int power) {
    size_t w = 0;
    /* An unlink nothing made durable may not have happened -- but only
     * while the name is still free. */
    for (size_t i = 0; power && i < d->n; i++) {
        sfile *f = d->files[i];
        if (f->removed && f->durable && rng_hit(r, 0.3) &&
            !disk_find(d, f->name, strlen(f->name))) f->removed = 0;
    }
    for (size_t i = 0; i < d->n; i++) {
        sfile *f = d->files[i];
        int lost = f->removed || (power && !f->durable && rng_hit(r, 0.5));
        if (lost) { file_free(f); continue; }
        int done = 0;
        for (size_t k = 0; k < w; k++) done |= d->files[k]->node == f->node;
        if (done) { f->durable = 1; d->files[w++] = f; continue; }
        if (power) {
            size_t keep = (size_t)rng_in(r, 0, (int64_t)f->node->nops);
            for (size_t k = 0; k < keep; k++) image_apply(&f->node->kept, &f->node->ops[k], (size_t)-1);
            if (keep < f->node->nops && rng_hit(r, 0.5) && f->node->ops[keep].bytes.len)
                image_apply(&f->node->kept, &f->node->ops[keep],
                            (size_t)rng_in(r, 0, (int64_t)f->node->ops[keep].bytes.len));
            f->node->seen.len = 0;
            put(&f->node->seen, f->node->kept.data, f->node->kept.len);
        } else {
            f->node->kept.len = 0;
            put(&f->node->kept, f->node->seen.data, f->node->seen.len);
        }
        f->durable = 1;
        ops_clear(f);
        d->files[w++] = f;
    }
    d->n = w;
    d->fuse = -1;
    d->dead = 0;
}

/* NUL-separated names, which is how every listing here is passed. */
static void disk_list(const sdisk *d, dbuf *out) {
    for (size_t i = 0; i < d->n; i++)
        if (!d->files[i]->removed)
            put(out, d->files[i]->name, strlen(d->files[i]->name) + 1);
}

/* ---- the world ---------------------------------------------------------- */

typedef struct { uint64_t index, term, id; } owed;
typedef struct {
    uint64_t token, floor;    /* the barrier; the term's floor, while parked  */
    uint64_t must;            /* acknowledged by anybody before this began    */
    uint64_t shows;           /* the index the answer was read at             */
    int      done;            /* performed; waiting for its proof             */
} readq;

typedef struct {
    int        id;
    int        exists, up, gone;    /* gone: removed and switched off         */
    uint32_t   epoch;               /* incarnation: a reply to a dead process
                                       has no connection to arrive on         */
    sdisk      disk;
    bj_ns      ns;
    sst       *store;
    elog      *lent;
    raft_node *n;
    dbuf       boot;                /* the member set it was started with     */
    uint64_t   applied, hash, config_index;
    uint64_t   floor;               /* replica.c's lin_floor                  */
    int        led;
    uint64_t   seen_commit, facts;  /* highest commit seen / recorded         */
    uint64_t   led_term;
    int64_t    clock_off;
    double     clock_rate;
    int64_t    paused_until;
    owed      *owes;  size_t nowes, cowes;
    uint64_t  *asked; size_t nasked, casked;     /* requests still unanswered */
    readq      reads[8];
    /* A snapshot begun and not yet committed: what it is of, and when its
     * copy will have finished. Gone with the process. */
    struct { uint64_t gen, at, term, origin; int64_t due; snapcopy *copy; dbuf config, want; } snap;
    /* An install whose log is in place and whose files are not yet. */
    uint64_t   restoring; int64_t restore_due; snapcopy *stage;
    uint64_t   origin;              /* the live file the last one was of      */
} node;

typedef enum { EV_MSG, EV_TIMEOUT, EV_PASS, EV_BOOT, EV_CLIENT, EV_ADMIN, EV_CHAOS, EV_HEAL_LINKS } ev_kind;

typedef struct {
    int64_t  at;
    uint64_t seq;
    ev_kind  kind;
    int      from, to, reply;
    uint32_t epoch;            /* of the node the request came from          */
    uint64_t corr;
    dbuf     bytes;
} event;

typedef struct {
    uint64_t term, hash, chain, id, seen_term;
    int      type;
} fact;                        /* one committed index                        */

typedef struct {               /* what a seed turns on                       */
    int     founders;
    double  drop, dup, tail;
    int64_t tail_ms, lag_ms, request_ms;
    double  crash, tear, split, oneway, pause, wedge;
    int     churn, transfers;
    uint64_t snap_every;
    uint32_t chunk, batch;
    double  drift;
    int64_t chaos_ms;
} plan;

typedef struct {
    uint64_t events, elections, crashes, torn, installs, snapshots, restores, configs, shared,
             promotions, acked, lost, unknown, reads, truncations, transfers, messages, commits;
} tally;

typedef struct {
    uint64_t seed;
    rng      r;
    int64_t  now;
    int      trace;
    plan     p;
    node     node[MAX_NODES + 1];   /* by id                                 */
    int      cut[MAX_NODES + 1][MAX_NODES + 1];
    int      calm;                  /* faults are over                       */
    event   *heap; size_t nheap, cheap; uint64_t seq;
    fact    *log;  size_t nlog, clog;       /* log[i] is index i; 0 is unused */
    uint64_t *lead; size_t clead;           /* term -> the member that led it */
    uint64_t acked_max;             /* highest index anybody was told about  */
    uint64_t next_id, last_id_acked, probe_id;
    uint8_t *fate; size_t cfate;    /* write id -> what became of it        */
    uint64_t members_mask, voters_mask;     /* of the newest committed set   */
    int      joining;               /* the id an admin is trying to add      */
    uint64_t digest;                /* of everything that happened           */
    tally    t;
    char     fail[512];
} world;

static void say(world *w, const char *fmt, ...) {
    if (!w->trace) return;
    va_list ap;
    printf("%8" PRId64 "  ", w->now);
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
}

/* The first violation is the one that means something. */
static void broken(world *w, const char *fmt, ...) {
    if (w->fail[0]) return;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(w->fail, sizeof w->fail, fmt, ap);
    va_end(ap);
    say(w, "VIOLATION: %s", w->fail);
}

static event *push(world *w, ev_kind kind, int64_t after) {
    if (w->nheap == w->cheap) {
        size_t nc = w->cheap ? w->cheap * 2 : 256;
        event *nh = (event *)realloc(w->heap, nc * sizeof *nh);
        if (!nh) die_oom();
        w->heap = nh;
        w->cheap = nc;
    }
    event e;
    memset(&e, 0, sizeof e);
    e.at = w->now + after;
    e.seq = ++w->seq;
    e.kind = kind;
    size_t i = w->nheap++;
    while (i) {
        size_t up = (i - 1) / 2;
        if (w->heap[up].at <= e.at) break;      /* seq: later loses ties */
        w->heap[i] = w->heap[up];
        i = up;
    }
    w->heap[i] = e;
    return &w->heap[i];
}
static int before(const event *a, const event *b) {
    return a->at != b->at ? a->at < b->at : a->seq < b->seq;
}
static event pop(world *w) {
    event top = w->heap[0], last = w->heap[--w->nheap];
    size_t i = 0;
    for (;;) {
        size_t c = 2 * i + 1;
        if (c >= w->nheap) break;
        if (c + 1 < w->nheap && before(&w->heap[c + 1], &w->heap[c])) c++;
        if (!before(&w->heap[c], &last)) break;
        w->heap[i] = w->heap[c];
        i = c;
    }
    if (w->nheap) w->heap[i] = last;
    return top;
}

/* ---- member sets -------------------------------------------------------- */

static void put_record(bj_builder *b, int id) {
    char host[16];
    int n = snprintf(host, sizeof host, "n%d", id);
    bj_begin_object(b);
    bj_put_key(b, (const uint8_t *)"id", 2);   bj_put_int(b, id);
    bj_put_key(b, (const uint8_t *)"host", 4); bj_put_string(b, (const uint8_t *)host, (uint32_t)n);
    bj_put_key(b, (const uint8_t *)"port", 4); bj_put_int(b, 7000 + id);
    bj_end_object(b);
}
static void take_built(bj_builder *b, dbuf *out) {
    size_t len;
    const uint8_t *d = bj_builder_data(b, &len);
    if (!d) die_oom();
    out->len = 0;
    put(out, d, len);
    bj_builder_free(b);
}
static const uint8_t *field(const uint8_t *o, size_t len, const char *key, size_t *n) {
    const uint8_t *v; int found = 0;
    *n = 0;
    if (obj_get_field(o, len, (const uint8_t *)key, (uint32_t)strlen(key), &v, n, &found) || !found)
        return NULL;
    return v;
}
static uint64_t number(const uint8_t *o, size_t len, const char *key) {
    size_t n;
    const uint8_t *v = field(o, len, key, &n);
    uint64_t out = 0;
    cur c = { v, n, 0 };
    return v && !read_u64(&c, &out) ? out : 0;
}
/* Walk an array of records: bit `id` in *members, and in *voters unless it
 * says voting: false. With `b`, copy it too, lifting `promote`'s flag. */
static int walk_members(const uint8_t *a, size_t len, uint64_t *members, uint64_t *voters,
                        uint64_t promote, bj_builder *b) {
    *members = *voters = 0;
    cur c = { a, len, 0 };
    uint32_t count = 0;
    if (!a || array_begin(&c, &count)) return -1;
    for (uint32_t i = 0; i < count; i++) {
        size_t start = c.pos, n;
        if (skip_value(&c)) return -1;
        const uint8_t *rec = a + start;
        size_t rlen = c.pos - start;
        uint64_t id = number(rec, rlen, "id");
        if (id < 1 || id > MAX_NODES) return -1;
        const uint8_t *v = field(rec, rlen, "voting", &n);
        *members |= 1ULL << id;
        if (!(v && n && v[0] == BJ_TYPE_FALSE)) *voters |= 1ULL << id;
        if (!b) continue;
        if (id == promote) rmsg_record_with_voting(rec, (uint32_t)rlen, 1, b);
        else bj_put_raw(b, rec, (uint32_t)rlen);
    }
    return 0;
}
static int adopted_set(const node *nd, uint64_t *members, uint64_t *voters, uint64_t promote,
                       bj_builder *b) {
    uint32_t alen = 0; size_t n = 0;
    const uint8_t *a = rn_adopted(nd->n, &alen);
    const uint8_t *ms = a ? field(a, alen, "members", &n) : NULL;
    return walk_members(ms, n, members, voters, promote, b);
}
static int bits(uint64_t m) { int n = 0; while (m) { m &= m - 1; n++; } return n; }

/* ---- what must be true -------------------------------------------------- */

static uint64_t payload_id(int type, const uint8_t *p, size_t n) {
    uint64_t id = 0;
    if (type == EL_NORMAL && n >= sizeof id) memcpy(&id, p, sizeof id);
    return id;
}

/* `nd` says index `i` is committed. The first to say so defines it. */
enum { FATE_COMMITTED = 1, FATE_LOST = 2 };

/* A write is one or the other. A client told "lost" sends it again. */
static void fate(world *w, node *nd, uint64_t id, uint8_t what) {
    if (id >= w->cfate) {
        size_t cap = w->cfate ? w->cfate : 256;
        while (cap <= id) cap *= 2;
        uint8_t *nf = (uint8_t *)realloc(w->fate, cap);
        if (!nf) die_oom();
        memset(nf + w->cfate, 0, cap - w->cfate);
        w->fate = nf;
        w->cfate = cap;
    }
    w->fate[id] |= what;
    if (w->fate[id] == (FATE_COMMITTED | FATE_LOST))
        broken(w, "write %" PRIu64 " was reported lost and is committed (member %d)", id, nd->id);
}

static void check_committed(world *w, node *nd, uint64_t i) {
    uint64_t term; int type; const uint8_t *p; size_t n;
    if (elog_get(rn_log(nd->n), i, &term, &type, &p, &n)) {
        broken(w, "member %d cannot read committed entry %" PRIu64, nd->id, i);
        return;
    }
    uint64_t h = mix(0xcbf29ce484222325ULL ^ (uint64_t)type, p, n);
    if (i < w->nlog) {
        const fact *f = &w->log[i];
        if (f->term != term || f->type != type || f->hash != h)
            broken(w, "two committed entries at index %" PRIu64 ": member %d has (term %" PRIu64
                   ", type %d, write %" PRIu64 "), the cluster committed (term %" PRIu64
                   ", type %d, write %" PRIu64 ")", i, nd->id, term, type, payload_id(type, p, n),
                   f->term, f->type, f->id);
        return;
    }
    if (i > w->nlog) {
        broken(w, "member %d committed index %" PRIu64 " when nothing past %zu was committed",
               nd->id, i, w->nlog - 1);
        return;
    }
    if (w->nlog == w->clog) {
        w->clog *= 2;
        fact *nl = (fact *)realloc(w->log, w->clog * sizeof *nl);
        if (!nl) die_oom();
        w->log = nl;
    }
    fact f = { term, h, w->log[i - 1].chain, payload_id(type, p, n),
               elog_current_term(rn_log(nd->n)), type };
    /* Only commands change a state machine, so only they move its hash. */
    if (type == EL_NORMAL) f.chain = mix(f.chain + 1, &h, sizeof h);
    w->log[w->nlog++] = f;
    w->t.commits++;
    if (type == EL_NORMAL) fate(w, nd, f.id, FATE_COMMITTED);
    if (type == EL_CONFIG) {
        size_t mn;
        const uint8_t *ms = field(p, n, "members", &mn);
        if (walk_members(ms, mn, &w->members_mask, &w->voters_mask, 0, NULL))
            broken(w, "a CONFIG entry that cannot be read was committed at %" PRIu64, i);
        w->t.configs++;
        say(w, "committed %" PRIu64 ": members %" PRIx64 " voters %" PRIx64, i,
            w->members_mask, w->voters_mask);
    }
}

static void check_leader(world *w, node *nd) {
    elog *lg = rn_log(nd->n);
    uint64_t term = elog_current_term(lg);
    if (term == nd->led_term) return;
    nd->led_term = term;
    w->t.elections++;
    say(w, "member %d leads term %" PRIu64 " (log %" PRIu64 "..%" PRIu64 ")", nd->id, term,
        elog_base_index(lg), elog_last_index(lg));
    if (term >= w->clead) {
        size_t nc = (size_t)term * 2 + 64;
        uint64_t *nl = (uint64_t *)realloc(w->lead, nc * sizeof *nl);
        if (!nl) die_oom();
        memset(nl + w->clead, 0, (nc - w->clead) * sizeof *nl);
        w->lead = nl;
        w->clead = nc;
    }
    if (w->lead[term] && w->lead[term] != (uint64_t)nd->id)
        broken(w, "two leaders in term %" PRIu64 ": members %" PRIu64 " and %d", term,
               w->lead[term], nd->id);
    w->lead[term] = (uint64_t)nd->id;
    /* seen_term is at or after the term the entry really committed in, so
     * this can only excuse a leader, never accuse one wrongly. */
    for (uint64_t i = elog_base_index(lg) + 1; i < w->nlog; i++) {
        uint64_t t = 0;
        if (w->log[i].seen_term >= term) continue;
        if (elog_term_at(lg, i, &t) || t != w->log[i].term) {
            broken(w, "member %d leads term %" PRIu64 " without entry %" PRIu64
                   ", committed by term %" PRIu64 " (its log is %" PRIu64 "..%" PRIu64 ")",
                   nd->id, term, i, w->log[i].seen_term, elog_base_index(lg), elog_last_index(lg));
            return;
        }
    }
}

/* After anything that touched the node. */
static void check_node(world *w, node *nd) {
    if (!nd->up || w->fail[0]) return;
    uint64_t commit = rn_commit_index(nd->n), last = elog_last_index(rn_log(nd->n));
    if (commit < nd->seen_commit)
        broken(w, "member %d's commit index went back from %" PRIu64 " to %" PRIu64, nd->id,
               nd->seen_commit, commit);
    if (commit > nd->seen_commit && nd->seen_commit)
        say(w, "member %d (%s, term %" PRIu64 ") commits to %" PRIu64 ", log ends %" PRIu64, nd->id,
            rn_role(nd->n) == RAFT_LEADER ? "leader" : "follower", elog_current_term(rn_log(nd->n)),
            commit, last);
    nd->seen_commit = commit;
    while (nd->facts < commit && nd->facts < last && !w->fail[0]) check_committed(w, nd, ++nd->facts);
    if (rn_role(nd->n) == RAFT_LEADER) check_leader(w, nd);
    if (rn_effects_lost(nd->n)) broken(w, "member %d lost an effect", nd->id);
}

static void check_state(world *w, node *nd, const char *when) {
    if (nd->applied >= w->nlog) {
        broken(w, "member %d stands at %" PRIu64 " after %s, past everything committed", nd->id,
               nd->applied, when);
    } else if (nd->hash != w->log[nd->applied].chain) {
        broken(w, "member %d's state after %s is not the state at index %" PRIu64, nd->id, when,
               nd->applied);
    }
}

/* ---- the host: server/replica.c's half, restated ------------------------ */

static double draw(world *w) { return rng_01(&w->r); }
static int64_t node_now(const world *w, const node *nd) {
    return nd->clock_off + (int64_t)((double)w->now * nd->clock_rate);
}

/* The state machine: an append-only file of (applied, hash, crc) records.
 * The last whole one is the state, as a database's last commit is. */
typedef struct { uint64_t applied, hash, crc; } record;

static record live_last(node *nd) {
    record best = { 0, 0, 0 }, r;
    bj_io io;
    if (ns_open(&nd->disk, LIVE_NAME, sizeof LIVE_NAME - 1, 0, &io)) return best;
    for (uint64_t at = 0; io.read(io.ctx, at, (uint8_t *)&r, sizeof r) == (int64_t)sizeof r; at += sizeof r) {
        if (r.crc != mix(7, &r, 2 * sizeof(uint64_t))) break;
        best = r;
    }
    return best;
}
static int live_append(world *w, node *nd) {
    record r = { nd->applied, nd->hash, 0 };
    r.crc = mix(7, &r, 2 * sizeof(uint64_t));
    bj_io io;
    int e = ns_open(&nd->disk, LIVE_NAME, sizeof LIVE_NAME - 1, BJ_NS_CREATE, &io);
    if (!e) e = io.write(io.ctx, io.size(io.ctx) / sizeof r * sizeof r, (const uint8_t *)&r, sizeof r);
    if (!e && rng_hit(&w->r, 0.1)) e = io.sync(io.ctx);
    return e;
}

static void put_pair(bj_builder *b, const char *k, const char *v, size_t n) {
    bj_put_key(b, (const uint8_t *)k, (uint32_t)strlen(k));
    bj_put_string(b, (const uint8_t *)v, (uint32_t)n);
}
static int write_whole(node *nd, const dbuf *name, const void *p, uint32_t n) {
    bj_io io;
    int e = ns_open(&nd->disk, (const char *)name->data, (uint32_t)name->len,
                    BJ_NS_CREATE | BJ_NS_TRUNC, &io);
    if (!e && n) e = io.write(io.ctx, 0, (const uint8_t *)p, n);
    return e ? e : io.sync(io.ctx);
}
static void remove_list(node *nd, const dbuf *names) {
    for (size_t at = 0; at < names->len; at += strlen((const char *)names->data + at) + 1)
        ns_remove(&nd->disk, (const char *)names->data + at,
                  (uint32_t)strlen((const char *)names->data + at));
}
static void prune_logs(node *nd, uint64_t gen) {
    dbuf names = {0}, keep = {0}, old = {0};
    disk_list(&nd->disk, &names);
    if (!sst_log_name(nd->store, gen, &keep) &&
        !sst_prune_logs_plan(nd->store, names.data, (uint32_t)names.len, (const char *)keep.data,
                             (uint32_t)keep.len, &old)) remove_list(nd, &old);
    dbuf_free(&names); dbuf_free(&keep); dbuf_free(&old);
}

static void snap_drop(node *nd) {
    sc_free(nd->snap.copy);
    dbuf_free(&nd->snap.config);
    dbuf_free(&nd->snap.want);
    memset(&nd->snap, 0, sizeof nd->snap);
    if (nd->n) rn_hold_gen(nd->n, 0);
}

/* One an install overtook, or that failed. */
static void snap_abandon(node *nd) {
    sc_abandon(nd->snap.copy);
    snap_drop(nd);
}

/* The state in a new file, as a compaction leaves it. */
static int live_compact(node *nd) {
    static const char tmp[] = "live.tmp";
    record last = live_last(nd);
    if (!last.crc) return BJ_OK;
    dbuf name = {0};
    put(&name, tmp, sizeof tmp - 1);
    int e = write_whole(nd, &name, &last, sizeof last);
    dbuf_free(&name);
    return e ? e : disk_replace(&nd->disk, tmp, LIVE_NAME);
}

/* server/replica.c's snap_begin: the files as they stand, and who the
 * members are. */
static int snap_begin(world *w, node *nd) {
    elog *lg = rn_log(nd->n);
    uint64_t at = nd->applied, term = 0, gen = sst_next_gen(nd->store);
    int e = elog_term_at(lg, at, &term);
    if (e) return e;
    sfile *f = disk_find(&nd->disk, LIVE_NAME, sizeof LIVE_NAME - 1);
    if (f && (f->node->seen.len > 128 * sizeof(record) || rng_hit(&w->r, 0.3)) &&
        (e = live_compact(nd))) return e;

    static const char *const LIVE[2] = { LIVE_NAME, AUX_NAME };
    bj_builder *cfg = bj_builder_new();
    snapcopy *copy = nd->snap.copy = sc_new(&nd->ns, disk_link);
    if (!cfg || !copy) die_oom();
    bj_begin_object(cfg);
    bj_put_key(cfg, (const uint8_t *)"live", 4);
    bj_begin_array(cfg);
    dbuf name = {0}, held = {0}, latest = {0};
    for (int i = 0; i < 2; i++) {
        char role[3] = { 'f', (char)('0' + i), 0 };
        bj_io io;
        name.len = held.len = 0;
        if (!e) e = sst_data_name(nd->store, gen, role, 2, &name);
        if (!e) e = ns_open(&nd->disk, LIVE[i], (uint32_t)strlen(LIVE[i]), BJ_NS_CREATE, &io);
        if (e) break;
        sfile *live = (sfile *)io.ctx;
        sc_base base;
        int has = 0;
        if (i == 0) {
            nd->snap.origin = live->node->serial;
            put(&nd->snap.want, live->node->seen.data, live->node->seen.len);
            e = sst_latest(nd->store, &latest, &has);
        }
        if (!e && has) {
            size_t n;
            const uint8_t *files = field(latest.data, latest.len, "files", &n);
            cur c = { files, n, 0 };
            uint32_t count;
            if (!files || array_begin(&c, &count)) die_oom();
            size_t start = c.pos;
            if (skip_value(&c)) die_oom();
            e = sst_data_name(nd->store, sst_latest_gen(nd->store), role, 2, &held);
            base = (sc_base){ (const char *)held.data, (uint32_t)held.len,
                              number(c.d + start, c.pos - start, "size"),
                              (uint32_t)number(c.d + start, c.pos - start, "crc"),
                              nd->origin == live->node->serial };
        }
        if (!e) e = sc_add(copy, &io, live->node->seen.len, (const char *)name.data,
                           (uint32_t)name.len, has ? &base : NULL);
        bj_begin_object(cfg);
        put_pair(cfg, "role", role, 2);
        put_pair(cfg, "name", LIVE[i], strlen(LIVE[i]));
        bj_end_object(cfg);
    }
    bj_end_array(cfg);
    uint64_t ms, vs;
    bj_put_key(cfg, (const uint8_t *)"members", 7);
    bj_begin_array(cfg);
    adopted_set(nd, &ms, &vs, 0, cfg);
    bj_end_array(cfg);
    bj_end_object(cfg);
    if (e) bj_builder_free(cfg); else take_built(cfg, &nd->snap.config);
    dbuf_free(&name); dbuf_free(&held); dbuf_free(&latest);
    if (!e) e = sc_start(copy);
    if (e) { snap_abandon(nd); return e; }
    nd->snap.gen = gen;
    nd->snap.at = at;
    nd->snap.term = term;
    nd->snap.due = w->now + (rng_hit(&w->r, 0.5) ? 0 : rng_in(&w->r, 1, 400));
    rn_hold_gen(nd->n, gen);
    return BJ_OK;
}

/* snap_commit + compact_log_into. */
static int snap_commit(world *w, node *nd) {
    elog *lg = rn_log(nd->n);
    const uint64_t at = nd->snap.at, term = nd->snap.term, gen = nd->snap.gen;
    dbuf name = {0}, manifest = {0}, sweep = {0}, fbuf = {0};
    bj_builder *files = bj_builder_new();
    bj_begin_array(files);
    for (uint32_t i = 0; i < sc_count(nd->snap.copy); i++) {
        char role[3] = { 'f', (char)('0' + i), 0 };
        uint32_t len;
        const char *nm = sc_name(nd->snap.copy, i, &len);
        sfile *f = disk_find(&nd->disk, nm, len);
        if (i == 0 && (!f || f->node->seen.len != nd->snap.want.len ||
                       (f->node->seen.len &&
                        memcmp(f->node->seen.data, nd->snap.want.data, f->node->seen.len)) ||
                       sc_crc(nd->snap.copy, 0) !=
                           bjfile_crc32(0, nd->snap.want.data, (uint32_t)nd->snap.want.len)))
            broken(w, "member %d's snapshot at %" PRIu64 " is not a copy of its state then",
                   nd->id, at);
        bj_begin_object(files);
        put_pair(files, "role", role, 2);
        put_pair(files, "name", nm, len);
        bj_put_key(files, (const uint8_t *)"size", 4);
        bj_put_int(files, (int64_t)sc_size(nd->snap.copy, i));
        bj_put_key(files, (const uint8_t *)"crc", 3);
        bj_put_int(files, (int64_t)sc_crc(nd->snap.copy, i));
        bj_end_object(files);
        w->t.shared += nd->snap.copy->f[i].shared;
    }
    bj_end_array(files);
    take_built(files, &fbuf);
    int e = sst_manifest_encode(at, term, nd->snap.config.data, (uint32_t)nd->snap.config.len,
                                fbuf.data, (uint32_t)fbuf.len, &manifest);
    dbuf_free(&fbuf);
    if (!e) e = sst_manifest_name(nd->store, gen, &name);
    if (!e) e = write_whole(nd, &name, manifest.data, (uint32_t)manifest.len);
    if (!e) e = ns_sync(&nd->disk);
    if (!e) e = sst_adopt_committed(nd->store, gen, manifest.data, (uint32_t)manifest.len, &sweep);
    if (e) snap_abandon(nd);
    else { nd->origin = nd->snap.origin; snap_drop(nd); }

    name.len = 0;
    bj_io io;
    elog *fresh = NULL;
    if (!e) e = sst_log_name(nd->store, gen, &name);
    if (!e) e = ns_open(&nd->disk, (const char *)name.data, (uint32_t)name.len,
                        BJ_NS_CREATE | BJ_NS_TRUNC, &io);
    if (!e) e = rn_rebase_log(lg, &io, at, term, &fresh);
    if (!e) {
        elog *old = NULL;
        rn_swap_log(nd->n, fresh, &io, &old);
        if (old) { elog_free(old); nd->lent = NULL; }
        remove_list(nd, &sweep);
        ns_remove(&nd->disk, WAL_NAME, sizeof WAL_NAME - 1);
        prune_logs(nd, gen);
        w->t.snapshots++;
        say(w, "member %d snapshots at %" PRIu64, nd->id, at);
    } else {
        elog_free(fresh);
    }
    dbuf_free(&name); dbuf_free(&manifest); dbuf_free(&sweep);
    return e;
}

static void stage_drop(node *nd) {
    sc_free(nd->stage);
    nd->stage = NULL;
}
static uint32_t stage_name(char *out, size_t cap, int i) {
    return (uint32_t)snprintf(out, cap, "__stage__-%d.bj", i);
}

/* replica_adopt_begin: the log, and a copy of the files begun. */
static int host_adopt(world *w, node *nd) {
    uint64_t at = rn_adopt_boundary(nd->n);
    if (at < nd->applied) {
        broken(w, "member %d stands at %" PRIu64 " and would adopt a snapshot at %" PRIu64, nd->id,
               nd->applied, at);
        return BJ_OK;
    }
    if (nd->stage) { sc_abandon(nd->stage); stage_drop(nd); }
    elog *old = NULL;
    int e = rn_adopt_log(nd->n, &old);
    if (e) return e;
    if (old) { elog_free(old); nd->lent = NULL; }
    nd->restoring = nd->facts = at;
    nd->restore_due = w->now + (rng_hit(&w->r, 0.3) ? 0 : rng_in(&w->r, 1, 3000));
    rn_hold_campaign(nd->n, 1);
    nd->nowes = 0;
    if (!(nd->stage = sc_new(&nd->ns, NULL))) die_oom();
    dbuf name = {0};
    for (int i = 0; !e && i < 2; i++) {
        char role[3] = { 'f', (char)('0' + i), 0 }, to[32];
        uint32_t len = stage_name(to, sizeof to, i);
        bj_io io;
        name.len = 0;
        e = sst_data_name(nd->store, sst_latest_gen(nd->store), role, 2, &name);
        if (!e) e = ns_open(&nd->disk, (const char *)name.data, (uint32_t)name.len, 0, &io);
        if (!e) e = sc_add(nd->stage, &io, io.size(io.ctx), to, len, NULL);
    }
    dbuf_free(&name);
    if (!e) e = sc_start(nd->stage);
    say(w, "member %d takes the log of an install at %" PRIu64, nd->id, at);
    return e;
}

/* replica_adopt_finish: the files take the live ones' names. */
static int host_adopted(world *w, node *nd) {
    static const char *const LIVE[2] = { LIVE_NAME, AUX_NAME };
    for (int i = 0; i < 2; i++) {
        char from[32];
        stage_name(from, sizeof from, i);
        int e = disk_replace(&nd->disk, from, LIVE[i]);
        if (e) return e;
    }
    stage_drop(nd);
    nd->applied = nd->restoring;
    nd->restoring = 0;
    rn_hold_campaign(nd->n, 0);
    nd->origin = 0;
    nd->hash = live_last(nd).hash;
    w->t.installs++;
    say(w, "member %d adopts an install at %" PRIu64, nd->id, nd->applied);
    check_state(w, nd, "an install");
    return BJ_OK;
}

static int host_config(world *w, node *nd, const uint8_t *p, size_t n, uint64_t index) {
    size_t mn;
    const uint8_t *ms = field(p, n, "members", &mn);
    int e = ms ? rn_set_members(nd->n, ms, (uint32_t)mn) : RAFT_ERR_MEMBER;
    if (e) return e;
    nd->config_index = index;
    uint64_t members, voters;
    if (adopted_set(nd, &members, &voters, 0, NULL)) return RAFT_ERR_MEMBER;
    if (rn_role(nd->n) == RAFT_LEADER)
        for (int i = 1; i <= MAX_NODES; i++) rn_replicate(nd->n, (uint64_t)i);
    if (!(voters >> nd->id & 1) && rn_role(nd->n) != RAFT_FOLLOWER)
        rn_step_down(nd->n, elog_current_term(rn_log(nd->n)), draw(w));
    return BJ_OK;
}

static int host_apply(world *w, node *nd) {
    if (nd->restoring) return BJ_OK;
    while (nd->applied < rn_commit_index(nd->n) && nd->applied < elog_last_index(rn_log(nd->n))) {
        uint64_t i = nd->applied + 1, term; int type; const uint8_t *p; size_t n;
        int e = elog_get(rn_log(nd->n), i, &term, &type, &p, &n);
        if (e) return e;
        dbuf held = {0};
        put(&held, p, n);
        uint64_t h = mix(0xcbf29ce484222325ULL ^ (uint64_t)type, p, n);
        if (type == EL_CONFIG && i >= nd->config_index) e = host_config(w, nd, held.data, held.len, i);
        dbuf_free(&held);
        if (e) return e;
        nd->applied = i;
        if (type == EL_NORMAL) {
            nd->hash = mix(nd->hash + 1, &h, sizeof h);
            e = live_append(w, nd);
            if (e) return e;
        }
        rn_applied(nd->n, i);
    }
    return BJ_OK;
}

/* note_role: what a previous leader may have acknowledged is at or below
 * the log as this member took over. */
static void host_note_role(node *nd) {
    int lead = rn_role(nd->n) == RAFT_LEADER;
    if (lead && !nd->led) nd->floor = elog_last_index(rn_log(nd->n));
    nd->led = lead;
}

static void host_settled(world *w, node *nd, uint64_t index, int how) {
    for (size_t i = 0; i < nd->nowes; i++) {
        if (nd->owes[i].index != index) continue;
        owed o = nd->owes[i];
        nd->owes[i] = nd->owes[--nd->nowes];
        if (how == RN_SETTLED_UNKNOWN) { w->t.unknown++; return; }
        if (how == RN_SETTLED_LOST) {
            w->t.lost++;
            fate(w, nd, o.id, FATE_LOST);
            return;
        }
        if (index >= w->nlog || w->log[index].id != o.id) {
            broken(w, "member %d acknowledged write %" PRIu64 " at index %" PRIu64
                   ", which does not hold it", nd->id, o.id, index);
            return;
        }
        w->t.acked++;
        w->last_id_acked = o.id;
        if (index > w->acked_max) w->acked_max = index;
        if (o.id == w->probe_id) w->probe_id = 0;
        return;
    }
}

static void host_reads(world *w, node *nd) {
    for (size_t i = 0; i < sizeof nd->reads / sizeof nd->reads[0]; i++) {
        readq *q = &nd->reads[i];
        if (!q->token) continue;
        if (!q->done &&
            (rn_role(nd->n) != RAFT_LEADER || nd->floor != q->floor)) {
            rn_read_release(nd->n, q->token);       /* refused: ask the leader */
            memset(q, 0, sizeof *q);
            continue;
        }
        if (!q->done && nd->applied >= q->floor) { q->done = 1; q->shows = nd->applied; }
        int st = rn_read_state(nd->n, q->token);
        if (!st || (st > 0 && !q->done)) continue;
        if (st > 0) {
            if (q->shows < q->must)
                broken(w, "member %d answered a read from index %" PRIu64 " when %" PRIu64
                       " had been acknowledged before it began", nd->id, q->shows, q->must);
            if (q->shows > w->acked_max) w->acked_max = q->shows;
            w->t.reads++;
        }
        rn_read_release(nd->n, q->token);
        memset(q, 0, sizeof *q);
    }
}

/* ---- the network -------------------------------------------------------- */

static int64_t latency(world *w) {
    if (w->calm) return rng_in(&w->r, 1, 3);
    if (rng_hit(&w->r, w->p.tail)) return rng_in(&w->r, 1, w->p.tail_ms);
    return rng_in(&w->r, 1, w->p.lag_ms);
}

/*
 * A request takes ONE answer, or one failure, and then nothing: that is
 * the transport's contract (server/peers.c's pending table), and the node counts votes on the strength of
 * it. Requests may still arrive twice; their second answer dies here.
 */
static void ask(node *nd, uint64_t corr) {
    if (nd->nasked == nd->casked) {
        nd->casked = nd->casked ? nd->casked * 2 : 32;
        uint64_t *na = (uint64_t *)realloc(nd->asked, nd->casked * sizeof *na);
        if (!na) die_oom();
        nd->asked = na;
    }
    nd->asked[nd->nasked++] = corr;
}
static int answered(node *nd, uint64_t corr) {
    for (size_t i = 0; i < nd->nasked; i++) {
        if (nd->asked[i] != corr) continue;
        nd->asked[i] = nd->asked[--nd->nasked];
        return 1;
    }
    return 0;
}

static void crash(world *w, node *nd, int power);

/* A member whose disk died mid-call is a dead process: nothing it was
 * about to say is said. Every engine call ends here. */
static int fell_over(world *w, node *nd) {
    if (!nd->disk.dead) return 0;
    w->t.torn++;
    crash(w, nd, rng_hit(&w->r, 0.6));
    return 1;
}

static void boot_joined(world *w, const uint8_t *members, uint32_t len);

/* The outbox. `epoch` is the asker's, for the replies in it. */
static void flush(world *w, node *nd, uint32_t epoch) {
    if (fell_over(w, nd)) return;
    check_node(w, nd);
    uint32_t count = rn_out_count(nd->n);
    for (uint32_t i = 0; i < count; i++) {
        uint32_t len = 0;
        const uint8_t *b = rn_out_bytes(nd->n, i, &len);
        int to = (int)rn_out_peer(nd->n, i), reply = rn_out_is_reply(nd->n, i);
        uint64_t corr = rn_out_corr(nd->n, i);
        if (!to) {      /* an administrator's answer */
            rmsg_membership m;
            if (!rmsg_read_membership_reply(b, len, &m) && m.ok && m.members && w->joining)
                boot_joined(w, m.members, m.members_len);
            continue;
        }
        if (to > MAX_NODES) { broken(w, "member %d addressed member %d", nd->id, to); break; }
        w->t.messages++;
        if (!reply) {
            event *t = push(w, EV_TIMEOUT, w->calm ? 200 : w->p.request_ms);
            t->to = nd->id;
            t->epoch = nd->epoch;
            t->corr = corr;
            ask(nd, corr);
        }
        int copies = 1;
        if (!w->calm) {
            if (rng_hit(&w->r, w->p.drop)) copies = 0;
            else if (rng_hit(&w->r, w->p.dup)) copies = 2;
        }
        while (copies--) {
            event *m = push(w, EV_MSG, latency(w));
            m->from = nd->id;
            m->to = to;
            m->reply = reply;
            m->corr = corr;
            m->epoch = reply ? epoch : nd->epoch;
            put(&m->bytes, b, len);
        }
    }
    rn_out_clear(nd->n);
}

static void halted(world *w, node *nd, const char *doing, int e) {
    if (e && !nd->disk.dead) broken(w, "member %d halted %s (error %d)", nd->id, doing, e);
}

/* ---- processes ---------------------------------------------------------- */

static void node_down(node *nd) {
    if (!nd->up) return;
    snap_drop(nd);
    stage_drop(nd);
    nd->restoring = 0;
    rn_free(nd->n);
    if (nd->lent) elog_free(nd->lent);
    sst_free(nd->store);
    nd->n = NULL; nd->lent = NULL; nd->store = NULL;
    nd->up = 0;
    nd->epoch++;
    nd->nowes = nd->nasked = 0;
    memset(nd->reads, 0, sizeof nd->reads);
}

static void crash(world *w, node *nd, int power) {
    say(w, "member %d %s", nd->id, power ? "loses power" : "is killed");
    node_down(nd);
    disk_crash(&nd->disk, &w->r, power);
    w->t.crashes++;
    if (!nd->gone) push(w, EV_BOOT, w->calm ? 10 : rng_in(&w->r, 1, 2000))->to = nd->id;
}

/* store_scan_adopt */
static void boot_store(world *w, node *nd) {
    dbuf names = {0};
    disk_list(&nd->disk, &names);
    if (sst_scan(nd->store, names.data ? names.data : (const uint8_t *)"", (uint32_t)names.len)) die_oom();
    dbuf_free(&names);
    for (uint32_t i = 0; i < sst_candidate_count(nd->store); i++) {
        uint32_t len = 0;
        const char *m = sst_candidate_manifest(nd->store, i, &len);
        sfile *f = m ? disk_find(&nd->disk, m, len) : NULL;
        if (!f || !f->node->seen.len ||
            sst_try_manifest(nd->store, i, f->node->seen.data, (uint32_t)f->node->seen.len)) continue;
        double sizes[4];
        uint64_t want[4];
        const int known = sc_manifest_sizes(f->node->seen.data, (uint32_t)f->node->seen.len, want, 4) > 0;
        uint32_t n = sst_pending_count(nd->store);
        for (uint32_t k = 0; k < n && k < 4; k++) {
            const char *pn = sst_pending_name(nd->store, k, &len);
            sfile *pf = pn ? disk_find(&nd->disk, pn, len) : NULL;
            bj_io io;
            if (pf && known && !ns_open(&nd->disk, pn, len, 0, &io)) (void)sc_trim(&io, want[k]);
            sizes[k] = pf ? (double)pf->node->seen.len : -1;
        }
        if (sst_confirm(nd->store, sizes, n)) continue;
        /* What it holds is what it was committed with, whatever was being
         * added to the same files when the lights went out. */
        dbuf name = {0};
        size_t fn;
        const uint8_t *files = field(f->node->seen.data, f->node->seen.len, "files", &fn);
        cur c = { files, fn, 0 };
        uint32_t count = 0;
        if (!files || array_begin(&c, &count) || !count || skip_value(&c)) die_oom();
        sst_data_name(nd->store, sst_latest_gen(nd->store), "f0", 2, &name);
        sfile *got = disk_find(&nd->disk, (const char *)name.data, name.len);
        cur again = { files, fn, 0 };
        (void)array_begin(&again, &count);
        if (got && bjfile_crc32(0, got->node->seen.data, (uint32_t)got->node->seen.len) !=
                       (uint32_t)number(files + again.pos, c.pos - again.pos, "crc"))
            broken(w, "member %d's committed snapshot no longer matches its checksum", nd->id);
        dbuf_free(&name);
        return;
    }
}

/* open_best_log */
static int boot_log(node *nd) {
    dbuf names = {0}, cands = {0};
    disk_list(&nd->disk, &names);
    if (sst_log_candidates(nd->store, names.data ? names.data : (const uint8_t *)"",
                           (uint32_t)names.len, &cands)) die_oom();
    bj_io io;
    for (size_t at = 0; at < cands.len && !nd->lent; at += strlen((const char *)cands.data + at) + 1) {
        const char *nm = (const char *)cands.data + at;
        if (!ns_open(&nd->disk, nm, (uint32_t)strlen(nm), 0, &io) && io.size(io.ctx))
            nd->lent = elog_open(&io);
    }
    dbuf_free(&names); dbuf_free(&cands);
    if (nd->lent) return BJ_OK;
    int e = ns_open(&nd->disk, WAL_NAME, sizeof WAL_NAME - 1, BJ_NS_CREATE, &io);
    if (e) return e;
    nd->lent = rn_first_log(&io);
    return nd->lent ? BJ_OK : BJ_ERR_STATE;
}

static int copy_named(node *nd, const char *from, size_t flen, const char *to, size_t tlen) {
    sfile *f = disk_find(&nd->disk, from, flen);
    if (!f) return BJ_ERR_STATE;
    dbuf name = {0};
    put(&name, to, tlen);
    int e = write_whole(nd, &name, f->node->seen.data, (uint32_t)f->node->seen.len);
    dbuf_free(&name);
    return e;
}

/* restore_if_unusable */
static int boot_restore(world *w, node *nd) {
    dbuf latest = {0};
    int has = 0, e = sst_latest(nd->store, &latest, &has);
    if (e || !has) { dbuf_free(&latest); return e; }
    uint64_t at = number(latest.data, latest.len, "lastIncludedIndex");
    uint64_t term = number(latest.data, latest.len, "lastIncludedTerm");
    dbuf_free(&latest);
    uint64_t base = elog_base_index(nd->lent), gen = sst_latest_gen(nd->store);
    int unfinished = at > base;
    if (!at || (!unfinished && !(at == base && live_last(nd).applied < base))) return BJ_OK;
    say(w, "member %d restores its snapshot at %" PRIu64 " (log %" PRIu64 "..%" PRIu64 ")", nd->id,
        at, base, elog_last_index(nd->lent));
    w->t.restores++;
    dbuf name = {0};
    static const char *const LIVE[2] = { LIVE_NAME, AUX_NAME };
    for (int i = 0; !e && i < 2; i++) {
        char role[3] = { 'f', (char)('0' + i), 0 };
        name.len = 0;
        e = sst_data_name(nd->store, gen, role, 2, &name);
        if (!e) e = copy_named(nd, (const char *)name.data, name.len, LIVE[i], strlen(LIVE[i]));
    }
    if (!e && unfinished) {
        bj_io io;
        elog *fresh = NULL;
        name.len = 0;
        e = sst_log_name(nd->store, gen, &name);
        if (!e) e = ns_open(&nd->disk, (const char *)name.data, (uint32_t)name.len,
                            BJ_NS_CREATE | BJ_NS_TRUNC, &io);
        if (!e) e = rn_rebase_log(nd->lent, &io, at, term, &fresh);
        if (!e) { elog_free(nd->lent); nd->lent = fresh; }
    }
    dbuf_free(&name);
    return e;
}

/* replica_open. */
static void boot(world *w, node *nd) {
    if (nd->up || nd->gone || !nd->exists) return;
    nd->ns = (bj_ns){ &nd->disk, ns_open, ns_close, ns_remove, ns_sync };
    nd->origin = 0;
    nd->store = sst_new("snap", 4);
    if (!nd->store) die_oom();
    boot_store(w, nd);
    int e = boot_log(nd);
    if (!e) e = boot_restore(w, nd);
    if (!e) {
        dbuf sweep = {0};
        if (!sst_sweep_plan(nd->store, &sweep)) remove_list(nd, &sweep);
        dbuf_free(&sweep);
        if (sst_has_latest(nd->store)) prune_logs(nd, sst_latest_gen(nd->store));
        nd->n = rn_new((uint64_t)nd->id, nd->lent);
        if (!nd->n) die_oom();
        rn_set_ns(nd->n, &nd->ns);
        rn_set_snapstore(nd->n, nd->store);
        rn_set_chunk_bytes(nd->n, w->p.chunk);
        rn_set_limits(nd->n, w->p.batch);
        /* A founder's argv names its peers every time. One that joined is
         * started again with nothing but its own id, and has the set its
         * join answered with on its disk -- unless it never got as far as
         * an entry, when its operator joins it again. */
        sfile *f = disk_find(&nd->disk, JOINED_NAME, sizeof JOINED_NAME - 1);
        if (nd->id > w->p.founders && elog_last_index(nd->lent)) {
            e = f ? rn_set_members(nd->n, f->node->seen.data, (uint32_t)f->node->seen.len) : BJ_ERR_STATE;
        } else {
            dbuf name = {0};
            put(&name, JOINED_NAME, sizeof JOINED_NAME - 1);
            if (nd->id > w->p.founders) e = write_whole(nd, &name, nd->boot.data, (uint32_t)nd->boot.len);
            dbuf_free(&name);
            if (!e) e = rn_set_members(nd->n, nd->boot.data, (uint32_t)nd->boot.len);
        }
    }
    nd->config_index = 0;
    /* adopt_from_log: the last CONFIG in the log outranks argv. */
    if (!e) {
        uint64_t found = 0, term, covers = 0, newest = 0;
        uint64_t sure = live_last(nd).applied;
        if (elog_commit_index(nd->lent) > sure) sure = elog_commit_index(nd->lent);
        dbuf latest = {0};
        int has = 0;
        e = sst_latest(nd->store, &latest, &has);
        if (!e && has) {
            size_t cn, mn;
            const uint8_t *cfg = field(latest.data, latest.len, "config", &cn);
            const uint8_t *ms = cfg ? field(cfg, cn, "members", &mn) : NULL;
            covers = number(latest.data, latest.len, "lastIncludedIndex");
            if (ms) e = rn_set_members(nd->n, ms, (uint32_t)mn);
            nd->config_index = covers;
        }
        dbuf_free(&latest);
        int type; const uint8_t *p; size_t n;
        for (uint64_t i = elog_base_index(nd->lent) + 1; !e && i <= elog_last_index(nd->lent); i++) {
            e = elog_get(nd->lent, i, &term, &type, &p, &n);
            if (e || type != EL_CONFIG || i <= covers) continue;
            /* Changes serialize, so every CONFIG but the newest is proof
             * that the one before it committed. The newest is not proof of
             * anything until this member knows it did; the pump adopts it
             * then, as it does on a member that never restarted. */
            if (newest) found = newest;
            newest = i;
            if (i <= sure) found = i;
        }
        uint64_t ms, vs;
        if (!e && !found && newest && !nd->config_index && !adopted_set(nd, &ms, &vs, 0, NULL) &&
            bits(ms) == 1) found = newest;
        if (!e && found) {
            dbuf held = {0};
            e = elog_get(nd->lent, found, &term, &type, &p, &n);
            put(&held, p, n);
            if (!e) e = host_config(w, nd, held.data, held.len, found);
            dbuf_free(&held);
        }
    }
    nd->up = 1;
    if (e) {
        if (!nd->n) nd->n = rn_new((uint64_t)nd->id, nd->lent);
        halted(w, nd, "booting", e);
        fell_over(w, nd);
        return;
    }
    record live = live_last(nd);
    uint64_t base = elog_base_index(nd->lent);
    nd->hash = live.hash;
    nd->applied = live.applied > base ? live.applied : base;
    nd->facts = base;
    nd->led = 0;
    nd->led_term = 0;
    nd->floor = 0;
    uint64_t commit = elog_commit_index(nd->lent);
    rn_seed_commit(nd->n, nd->applied > commit ? nd->applied : commit);
    rn_applied(nd->n, nd->applied);
    nd->seen_commit = 0;
    nd->clock_off = rng_in(&w->r, 0, 1000000);
    nd->clock_rate = 1.0 + (rng_01(&w->r) * 2 - 1) * w->p.drift;
    nd->paused_until = 0;
    say(w, "member %d boots at %" PRIu64 " (log %" PRIu64 "..%" PRIu64 ", term %" PRIu64 ")", nd->id,
        nd->applied, base, elog_last_index(nd->lent), elog_current_term(nd->lent));
    check_state(w, nd, "a restart");
    rn_start(nd->n, node_now(w, nd), draw(w));
    if (rn_quorum(nd->n) == 1) {
        rn_campaign(nd->n, draw(w));
        rn_effects_clear(nd->n);
    }
    flush(w, nd, 0);
    if (!nd->up) return;
    event *t = push(w, EV_PASS, rng_in(&w->r, 1, 10));
    t->to = nd->id;
    t->epoch = nd->epoch;
}

static void boot_joined(world *w, const uint8_t *members, uint32_t len) {
    node *nd = &w->node[w->joining];
    uint64_t ms, vs;
    if (walk_members(members, len, &ms, &vs, 0, NULL) || !(ms >> w->joining & 1)) return;
    w->joining = 0;
    if (nd->exists) return;
    nd->exists = 1;
    nd->boot.len = 0;
    put(&nd->boot, members, len);
    push(w, EV_BOOT, 1)->to = nd->id;
}

/* One turn of the server's loop: replica_tick, then a pending adoption. */
static void host_pass(world *w, node *nd) {
    int e = BJ_OK;
    if (nd->restoring) {
        int copied = BJ_OK;
        sc_step(nd->stage, w->now >= nd->restore_due ? UINT64_MAX : (uint64_t)rng_in(&w->r, 1, 400));
        const int ready = sc_done(nd->stage, &copied) && w->now >= nd->restore_due &&
                          !rn_adopt_pending(nd->n);
        if (ready) halted(w, nd, "putting an install in place", copied ? copied : host_adopted(w, nd));
        if (fell_over(w, nd)) return;
    }
    const int overtaken = nd->restoring || rn_adopt_pending(nd->n) || rn_installing(nd->n);
    if (nd->snap.gen && (overtaken || sst_latest_gen(nd->store) >= nd->snap.gen ||
                         elog_base_index(rn_log(nd->n)) >= nd->snap.at)) snap_abandon(nd);
    int copied = 0, copy_e = BJ_OK;
    if (nd->snap.gen) {
        /* A stretch of it at a time, and what is left when it is due. */
        sc_step(nd->snap.copy, w->now >= nd->snap.due ? UINT64_MAX : (uint64_t)rng_in(&w->r, 1, 400));
        copied = sc_done(nd->snap.copy, &copy_e);
        if (copied && copy_e) snap_abandon(nd);
        if (fell_over(w, nd)) return;
    }
    if (nd->snap.gen ? copied && w->now >= nd->snap.due
                     : !overtaken && w->p.snap_every &&
                       nd->applied - elog_base_index(rn_log(nd->n)) >= w->p.snap_every) {
        e = nd->snap.gen ? snap_commit(w, nd) : snap_begin(w, nd);
        if (fell_over(w, nd)) return;
        /* The server says so and tries again; so does this, and the
         * seed's recovery check is what notices one that never works. */
        if (e) say(w, "member %d could not snapshot (error %d)", nd->id, e);
    }
    host_note_role(nd);
    halted(w, nd, "in a tick", rn_tick(nd->n, node_now(w, nd), draw(w)));
    flush(w, nd, 0);
    if (!nd->up) return;
    halted(w, nd, "applying", host_apply(w, nd));
    if (fell_over(w, nd)) return;
    for (uint32_t i = 0, n = rn_effect_count(nd->n); i < n; i++) {
        uint64_t arg = rn_effect_arg(nd->n, i);
        switch (rn_effect_kind_at(nd->n, i)) {
        case RN_EFFECT_SETTLED: host_settled(w, nd, arg, rn_effect_flag(nd->n, i)); break;
        case RN_EFFECT_TRUNCATED: w->t.truncations++; break;
        case RN_EFFECT_TRANSFER: w->t.transfers += rn_effect_flag(nd->n, i) != 0; break;
        case RN_EFFECT_PROMOTE: {
            if (rn_role(nd->n) != RAFT_LEADER || rn_config_in_flight(nd->n)) break;
            bj_builder *b = bj_builder_new();
            uint64_t ms, vs, at;
            dbuf set = {0};
            bj_begin_array(b);
            int bad = adopted_set(nd, &ms, &vs, arg, b);
            bj_end_array(b);
            take_built(b, &set);
            if (!bad && !rn_change_membership(nd->n, set.data, (uint32_t)set.len, &at)) {
                w->t.promotions++;
                say(w, "member %d promotes %" PRIu64 " at %" PRIu64, nd->id, arg, at);
            }
            dbuf_free(&set);
            break;
        }
        default: break;
        }
    }
    rn_effects_clear(nd->n);
    flush(w, nd, 0);
    if (!nd->up) return;
    host_reads(w, nd);
    if (rn_adopt_pending(nd->n)) {
        halted(w, nd, "adopting an install", host_adopt(w, nd));
        if (fell_over(w, nd)) return;
        check_node(w, nd);
    }
}

/* ---- what happens ------------------------------------------------------- */

static void on_message(world *w, event *m) {
    node *nd = &w->node[m->to];
    if (!w->calm && w->cut[m->from][m->to]) return;
    if (!nd->up) {
        /* Refused at once -- if the asker is still there to be told. */
        if (!m->reply && !w->cut[m->to][m->from]) {
            event *t = push(w, EV_TIMEOUT, 1);
            t->to = m->from; t->epoch = m->epoch; t->corr = m->corr;
        }
        return;
    }
    if (m->reply && m->epoch != nd->epoch) return;
    if (nd->paused_until > w->now) {
        event *again = push(w, EV_MSG, nd->paused_until - w->now + rng_in(&w->r, 0, 3));
        dbuf held = m->bytes;
        memset(&m->bytes, 0, sizeof m->bytes);
        again->from = m->from; again->to = m->to; again->reply = m->reply;
        again->epoch = m->epoch; again->corr = m->corr; again->bytes = held;
        return;
    }
    if (m->reply) {
        if (!answered(nd, m->corr)) return;
        rn_on_reply(nd->n, m->corr, m->bytes.data, (uint32_t)m->bytes.len, draw(w));
    } else {
        halted(w, nd, "handling a message",
               rn_handle(nd->n, m->corr, m->bytes.data, (uint32_t)m->bytes.len, draw(w)));
    }
    flush(w, nd, m->epoch);
    /* The loop often goes round between two messages, and often does not. */
    if (nd->up && rng_hit(&w->r, 0.5)) host_pass(w, nd);
}

static node *any_leader(world *w) {
    node *found[MAX_NODES];
    int n = 0;
    for (int i = 1; i <= MAX_NODES; i++)
        if (w->node[i].up && w->node[i].paused_until <= w->now &&
            rn_role(w->node[i].n) == RAFT_LEADER) found[n++] = &w->node[i];
    return n ? found[rng_in(&w->r, 0, n - 1)] : NULL;     /* maybe a deposed one */
}

static uint64_t client_write(world *w, node *nd) {
    /* A socket is served after the tick that read the peers has drained the
     * node, never between the two (raft_node.h, "completions"). */
    if (rn_effect_count(nd->n)) {
        host_pass(w, nd);
        if (!nd->up || rn_role(nd->n) != RAFT_LEADER) return 0;
    }
    uint8_t body[4][256];
    const uint8_t *ps[4];
    uint32_t lens[4], count = (uint32_t)rng_in(&w->r, 1, 4), got = 0;
    uint64_t at[4], first = w->next_id;
    for (uint32_t i = 0; i < count; i++) {
        memset(body[i], 0, sizeof body[i]);
        uint64_t id = w->next_id++;
        memcpy(body[i], &id, sizeof id);
        ps[i] = body[i];
        lens[i] = (uint32_t)rng_in(&w->r, 8, rng_hit(&w->r, 0.2) ? 256 : 24);
    }
    int e = rn_propose_batch(nd->n, EL_NORMAL, ps, lens, count, at, &got);
    if (e && e != RAFT_ERR_CAPACITY) halted(w, nd, "proposing", e);
    for (uint32_t i = 0; i < got; i++) {
        if (nd->nowes == nd->cowes) {
            nd->cowes = nd->cowes ? nd->cowes * 2 : 32;
            owed *no = (owed *)realloc(nd->owes, nd->cowes * sizeof *no);
            if (!no) die_oom();
            nd->owes = no;
        }
        nd->owes[nd->nowes++] = (owed){ at[i], elog_current_term(rn_log(nd->n)), first + i };
    }
    flush(w, nd, 0);
    return got ? first : 0;
}

static void client_read(world *w, node *nd) {
    for (size_t i = 0; i < sizeof nd->reads / sizeof nd->reads[0]; i++) {
        readq *q = &nd->reads[i];
        if (q->token) continue;
        uint64_t token, index;
        if (rn_read_barrier(nd->n, &token, &index)) return;
        host_note_role(nd);
        *q = (readq){ token, nd->floor, w->acked_max, nd->applied, nd->applied >= nd->floor };
        flush(w, nd, 0);
        return;
    }
}

static void on_client(world *w) {
    node *nd = any_leader(w);
    if (nd) {
        if (rng_hit(&w->r, 0.75)) client_write(w, nd);
        else client_read(w, nd);
    }
    push(w, EV_CLIENT, rng_in(&w->r, 1, 40));
}

/* Joins, leaves and transfers: one administrator, not a careful one. */
static void on_admin(world *w) {
    node *nd = any_leader(w);
    push(w, EV_ADMIN, rng_in(&w->r, 100, 2000));
    if (!nd || w->calm) return;
    dbuf msg = {0};
    if (w->p.transfers && rng_hit(&w->r, 0.4)) {
        rn_transfer(nd->n, (uint64_t)rng_in(&w->r, 1, MAX_NODES));
    } else if (w->p.churn && (w->joining || rng_hit(&w->r, 0.6))) {
        for (int i = w->p.founders + 1; !w->joining && i <= MAX_NODES; i++)
            if (!w->node[i].exists) w->joining = i;
        if (w->joining) {
            dbuf rec = {0};
            bj_builder *b = bj_builder_new();
            put_record(b, w->joining);
            take_built(b, &rec);
            if (rmsg_build_join(rec.data, (uint32_t)rec.len, &msg)) die_oom();
            dbuf_free(&rec);
            say(w, "an administrator asks %d to add %d", nd->id, w->joining);
        }
    } else if (w->p.churn) {
        uint64_t ms, vs;
        int id = (int)rng_in(&w->r, 1, MAX_NODES);
        if (!adopted_set(nd, &ms, &vs, 0, NULL) && (ms >> id & 1) && bits(vs & ~(1ULL << id)) >= 1) {
            if (rmsg_build_leave((uint64_t)id, &msg)) die_oom();
            say(w, "an administrator asks %d to remove %d", nd->id, id);
        }
    }
    if (msg.len) halted(w, nd, "changing membership",
                        rn_handle(nd->n, w->next_id++ | 1ULL << 48, msg.data, (uint32_t)msg.len, draw(w)));
    dbuf_free(&msg);
    flush(w, nd, 0);
}

static void on_chaos(world *w) {
    push(w, EV_CHAOS, rng_in(&w->r, 20, 400));
    node *nd = &w->node[rng_in(&w->r, 1, MAX_NODES)];
    if (nd->up && rng_hit(&w->r, w->p.crash)) crash(w, nd, rng_hit(&w->r, 0.7));
    if (nd->up && nd->disk.fuse < 0 && rng_hit(&w->r, w->p.tear)) nd->disk.fuse = (long)rng_in(&w->r, 1, 40);
    if (nd->up && rng_hit(&w->r, w->p.pause)) {
        nd->paused_until = w->now + rng_in(&w->r, 50, 1500);
        say(w, "member %d stops until %" PRId64, nd->id, nd->paused_until);
    }
    if (rng_hit(&w->r, w->p.split)) {
        uint64_t side = rng_next(&w->r);
        for (int a = 1; a <= MAX_NODES; a++)
            for (int b = 1; b <= MAX_NODES; b++)
                w->cut[a][b] = (side >> a & 1) != (side >> b & 1);
        say(w, "the network splits: %" PRIx64, side & ((2ULL << MAX_NODES) - 2));
        push(w, EV_HEAL_LINKS, rng_in(&w->r, 100, 3000));
    }
    if (rng_hit(&w->r, w->p.oneway)) {
        int a = (int)rng_in(&w->r, 1, MAX_NODES), b = (int)rng_in(&w->r, 1, MAX_NODES);
        if (a != b) w->cut[a][b] = 1;
        push(w, EV_HEAL_LINKS, rng_in(&w->r, 100, 2000));
    }
    /* Removed, and somebody finally switches it off -- once a leader that
     * stays has said the removal is done, and not before. */
    int told = 0;
    for (int i = 1; i <= MAX_NODES; i++) {
        uint64_t ms, vs;
        node *o = &w->node[i];
        if (o != nd && o->up && rn_role(o->n) == RAFT_LEADER && (w->members_mask >> i & 1) &&
            !adopted_set(o, &ms, &vs, 0, NULL) && !(ms >> nd->id & 1)) told = 1;
    }
    if (nd->up && told && !(w->members_mask >> nd->id & 1) && rng_hit(&w->r, 0.3)) {
        say(w, "member %d is switched off", nd->id);
        node_down(nd);
        nd->gone = 1;
    }
}

static void step(world *w) {
    event e = pop(w);
    w->now = e.at;
    w->t.events++;
    uint64_t was[4] = { (uint64_t)e.at, (uint64_t)e.kind, (uint64_t)e.to, e.corr };
    w->digest = mix(mix(w->digest, was, sizeof was), e.bytes.data, e.bytes.len);
    node *nd = &w->node[e.to];
    switch (e.kind) {
    case EV_MSG: on_message(w, &e); break;
    case EV_TIMEOUT:
        if (!nd->up || nd->epoch != e.epoch) break;
        if (!answered(nd, e.corr)) break;
        rn_on_fail(nd->n, e.corr);
        flush(w, nd, 0);
        break;
    case EV_PASS: {
        if (!nd->up || nd->epoch != e.epoch) break;
        int64_t wait = nd->paused_until - w->now;
        if (wait <= 0) host_pass(w, nd);
        if (!nd->up) break;
        event *t = push(w, EV_PASS, wait > 0 ? wait : 10);
        t->to = nd->id;
        t->epoch = nd->epoch;
        break;
    }
    case EV_BOOT: boot(w, nd); break;
    case EV_CLIENT: on_client(w); break;
    case EV_ADMIN: on_admin(w); break;
    case EV_CHAOS: if (!w->calm) on_chaos(w); break;
    case EV_HEAL_LINKS: memset(w->cut, 0, sizeof w->cut); break;
    }
    dbuf_free(&e.bytes);
}

/* ---- one seed ----------------------------------------------------------- */

/* A different SUBSET of faults per seed, not all of them every time: some
 * bugs need a quiet network to get far enough to happen. */
static plan draw_plan(rng *r) {
    static const int     FOUNDERS[] = { 1, 2, 3, 3, 3, 3, 4, 5 };
    static const uint64_t SNAPS[] = { 0, 5, 15, 40, 120 };
    static const uint32_t CHUNKS[] = { 20, 64, 65536 }, BATCHES[] = { 1, 100, 600, 65536 };
    static const int64_t REQUESTS[] = { 100, 500, 5000 };
    plan p;
    memset(&p, 0, sizeof p);
    p.founders = FOUNDERS[rng_in(r, 0, 7)];
    if (rng_hit(r, 0.6)) p.drop = rng_01(r) * 0.2;
    if (rng_hit(r, 0.5)) p.dup = rng_01(r) * 0.2;
    if (rng_hit(r, 0.6)) p.tail = rng_01(r) * 0.2;
    p.tail_ms = rng_in(r, 50, 4000);
    p.lag_ms = rng_in(r, 1, 20);
    p.request_ms = REQUESTS[rng_in(r, 0, 2)];
    if (rng_hit(r, 0.7)) p.crash = rng_01(r) * 0.5;
    if (rng_hit(r, 0.6)) p.tear = rng_01(r) * 0.5;
    if (rng_hit(r, 0.5)) p.split = rng_01(r) * 0.3;
    if (rng_hit(r, 0.3)) p.oneway = rng_01(r) * 0.3;
    if (rng_hit(r, 0.4)) p.pause = rng_01(r) * 0.3;
    p.churn = rng_hit(r, 0.5);
    p.transfers = rng_hit(r, 0.3);
    p.snap_every = SNAPS[rng_in(r, 0, 4)];
    p.chunk = CHUNKS[rng_in(r, 0, 2)];
    p.batch = BATCHES[rng_in(r, 0, 3)];
    if (rng_hit(r, 0.5)) p.drift = 0.2;
    p.chaos_ms = rng_in(r, 2000, 20000);
    return p;
}

/* Everyone agrees, and the write that proves it went through. */
static int converged(world *w, char *why, size_t cap) {
    node *lead = NULL;
    for (int i = 1; i <= MAX_NODES; i++) {
        node *nd = &w->node[i];
        if (!(w->members_mask >> i & 1)) continue;
        if (!nd->up) { snprintf(why, cap, "member %d is not running", i); return 0; }
        if (rn_role(nd->n) != RAFT_LEADER) continue;
        if (lead) { snprintf(why, cap, "members %d and %d both lead", lead->id, i); return 0; }
        lead = nd;
    }
    if (!lead) { snprintf(why, cap, "nobody leads"); return 0; }
    for (int i = 1; i <= MAX_NODES; i++) {
        node *nd = &w->node[i];
        uint64_t ms, vs;
        if (!(w->members_mask >> i & 1)) continue;
        if (nd->applied + 1 != w->nlog || elog_last_index(rn_log(nd->n)) != nd->applied) {
            snprintf(why, cap, "member %d is at %" PRIu64 " of %zu (log ends %" PRIu64 ")", i,
                     nd->applied, w->nlog - 1, elog_last_index(rn_log(nd->n)));
            return 0;
        }
        if (adopted_set(nd, &ms, &vs, 0, NULL) || ms != w->members_mask || vs != w->voters_mask) {
            snprintf(why, cap, "member %d believes the members are %" PRIx64 " (voters %" PRIx64
                     "), and the cluster committed %" PRIx64 " (%" PRIx64 ")", i, ms, vs,
                     w->members_mask, w->voters_mask);
            return 0;
        }
    }
    if (w->members_mask != w->voters_mask) { snprintf(why, cap, "a learner was never promoted"); return 0; }
    if (w->probe_id) { snprintf(why, cap, "a write is still unacknowledged"); return 0; }
    return 1;
}

static void run_seed(uint64_t seed, int trace, world *w) {
    memset(w, 0, sizeof *w);
    w->seed = seed;
    w->trace = trace;
    w->r.s = seed * 0x2545F4914F6CDD1DULL + 1;
    w->next_id = 1;
    w->p = draw_plan(&w->r);
    w->clog = 1024;
    w->log = (fact *)calloc(w->clog, sizeof *w->log);
    if (!w->log) die_oom();
    w->nlog = 1;
    say(w, "seed %" PRIu64 ": %d founders, drop %.2f dup %.2f tail %.2f/%" PRId64 "ms lag %" PRId64
        "ms timeout %" PRId64 "ms", seed, w->p.founders, w->p.drop, w->p.dup, w->p.tail, w->p.tail_ms,
        w->p.lag_ms, w->p.request_ms);
    say(w, "  crash %.2f tear %.2f split %.2f oneway %.2f pause %.2f, churn %d transfers %d, "
        "snapshot every %" PRIu64 ", chunk %u batch %u, for %" PRId64 "ms", w->p.crash, w->p.tear,
        w->p.split, w->p.oneway, w->p.pause, w->p.churn, w->p.transfers, w->p.snap_every, w->p.chunk,
        w->p.batch, w->p.chaos_ms);

    for (int i = 1; i <= MAX_NODES; i++) { w->node[i].id = i; w->node[i].disk.fuse = -1; }
    bj_builder *b = bj_builder_new();
    bj_begin_array(b);
    for (int i = 1; i <= w->p.founders; i++) {
        put_record(b, i);
        w->members_mask |= 1ULL << i;
    }
    bj_end_array(b);
    w->voters_mask = w->members_mask;
    dbuf set = {0};
    take_built(b, &set);
    for (int i = 1; i <= w->p.founders; i++) {
        w->node[i].exists = 1;
        put(&w->node[i].boot, set.data, set.len);
        push(w, EV_BOOT, rng_in(&w->r, 0, 300))->to = i;
    }
    dbuf_free(&set);
    push(w, EV_CLIENT, 1);
    push(w, EV_ADMIN, 500);
    push(w, EV_CHAOS, 100);

    while (!w->fail[0] && w->now < w->p.chaos_ms) step(w);

    /* The faults stop. What was already in the network still arrives. */
    say(w, "-- calm --");
    w->calm = 1;
    w->joining = 0;
    memset(w->cut, 0, sizeof w->cut);
    for (int i = 1; i <= MAX_NODES; i++) {
        w->node[i].paused_until = 0;
        w->node[i].disk.fuse = -1;
        if (!w->node[i].up) push(w, EV_BOOT, 1)->to = i;
    }
    /* Clients keep going for a while -- traffic is what heals some things
     * and hides others -- and then one write has to be enough. */
    int64_t quiet = w->now + 2000, limit = w->now + 60000, look = quiet;
    char why[256] = "";
    int probed = 0;
    while (!w->fail[0] && w->nheap) {
        if (w->heap[0].kind == EV_CLIENT && w->heap[0].at >= quiet) { pop(w); continue; }
        step(w);
        if (w->now < look) continue;
        look = w->now + 100;
        /* A member admitted whose reply was lost: its operator tries again. */
        node *lead = any_leader(w);
        for (int i = 1; lead && i <= MAX_NODES; i++) {
            node *nd = &w->node[i];
            if (!(w->members_mask >> i & 1) || nd->up) continue;
            uint32_t alen = 0; size_t n;
            const uint8_t *a = rn_adopted(lead->n, &alen), *ms = a ? field(a, alen, "members", &n) : NULL;
            if (nd->exists || !ms) continue;
            nd->exists = 1;
            put(&nd->boot, ms, n);
            push(w, EV_BOOT, 1)->to = i;
        }
        if (!probed || (w->probe_id && w->now > w->p.chaos_ms + 2000 + 5000 * probed)) {
            if (lead && (w->probe_id = client_write(w, lead))) probed++;
            snprintf(why, sizeof why, "nobody would take a write");
        } else if (converged(w, why, sizeof why)) {
            break;
        }
        if (w->now > limit) { broken(w, "a healthy cluster did not recover: %s", why); break; }
    }

    for (int i = 1; i <= MAX_NODES; i++) {
        node_down(&w->node[i]);
        disk_free(&w->node[i].disk);
        dbuf_free(&w->node[i].boot);
        free(w->node[i].owes);
        free(w->node[i].asked);
    }
    for (size_t i = 0; i < w->nheap; i++) dbuf_free(&w->heap[i].bytes);
    free(w->heap);
    free(w->log);
    free(w->lead);
    free(w->fate);
}

/* ---- main --------------------------------------------------------------- */

#define SHOW_FAILURES 10

int main(int argc, char **argv) {
    static world w;
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (argc > 2 && !strcmp(argv[1], "--seed")) {
        run_seed(strtoull(argv[2], NULL, 10), 1, &w);
        printf(w.fail[0] ? "FAILED: %s\n" : "passed%s\n", w.fail);
        return w.fail[0] != 0;
    }
    uint64_t count = argc > 1 ? strtoull(argv[1], NULL, 10) : 500;
    uint64_t first = argc > 2 ? strtoull(argv[2], NULL, 10) : 1;
    uint64_t failed = 0;
    tally sum;
    memset(&sum, 0, sizeof sum);
    for (uint64_t s = first; s < first + count; s++) {
        run_seed(s, 0, &w);
        uint64_t *into = (uint64_t *)&sum;
        const uint64_t *from = (const uint64_t *)&w.t;
        for (size_t i = 0; i < sizeof sum / sizeof *into; i++) into[i] += from[i];
        if (w.fail[0]) {
            if (failed++ < SHOW_FAILURES)
                printf("seed %" PRIu64 " FAILED at %" PRId64 "ms: %s\n", s, w.now, w.fail);
        }
        if (s == first) {
            /* The promise everything else rests on, checked rather than
             * claimed: the same seed is the same run. */
            uint64_t digest = w.digest;
            run_seed(s, 0, &w);
            if (w.digest != digest) { printf("seed %" PRIu64 " did not replay\n", s); return 1; }
        }
    }
    printf("%" PRIu64 " seeds from %" PRIu64 ": %" PRIu64 " events, %" PRIu64 " messages, %" PRIu64
           " elections, %" PRIu64 " crashes (%" PRIu64 " mid-write)\n", count, first, sum.events,
           sum.messages, sum.elections, sum.crashes, sum.torn);
    printf("  %" PRIu64 " commits, %" PRIu64 " writes acknowledged, %" PRIu64 " lost, %" PRIu64
           " unknown, %" PRIu64 " reads proved, %" PRIu64 " logs truncated\n", sum.commits,
           sum.acked, sum.lost, sum.unknown, sum.reads, sum.truncations);
    printf("  %" PRIu64 " snapshots, %" PRIu64 " installs adopted, %" PRIu64 " restored at boot, %"
           PRIu64 " files shared, %" PRIu64 " membership changes, %" PRIu64 " promotions, %" PRIu64 " transfers\n",
           sum.snapshots, sum.installs, sum.restores, sum.shared, sum.configs, sum.promotions, sum.transfers);
    if (failed) {
        printf("FAILED %" PRIu64 " of %" PRIu64 "; replay one with"
               " ./build/build-native.sh --sim-seed <seed>\n", failed, count);
        return 1;
    }
    /* A simulator that stopped provoking something passes for the wrong
     * reason. */
    if (count >= 200 && (!sum.torn || !sum.reads || !sum.lost || !sum.unknown || !sum.truncations || !sum.installs ||
                         !sum.restores || !sum.shared || !sum.promotions || !sum.transfers)) {
        printf("FAILED: these seeds never exercised something listed above as 0\n");
        return 1;
    }
    printf("passed\n");
    return 0;
}
