/* server/replica.c — see replica.h. */
#include "replica.h"

#include "group.h"
#include "applied.h"
#include "snapcopy.h"
#include "instns.h"     /* a file's second name, and which file a name is */
#include "readers.h"   /* the threads that perform long reads */
#include "writer.h"    /* the thread that performs applies */

#include "raft_node.h"
#include "raft_msg.h"      /* the member-record grammar; this file reads it */
#include "db_validate.h"   /* dc_strerror, and the two routing codes */
#include "entrylog.h"
#include "snapstore.h"     /* generations and the log-naming rule */
#include "bjfile.h"        /* bjfile_crc32, the store's checksum */
#include "binjson.h"
#include "bjcursor.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* The log, when no snapshot generation has been adopted. */
#define REPLICA_WAL "__wal__.bj"

/* The snapshot store's file prefix: "__snap__-<gen>-<role>.bj" and kin,
 * beside the log and the database directories in the root. Double
 * underscores for the same reason the log has them -- root_list refuses
 * to present these to a client as databases (they are files, and it
 * lists directories), and a person listing the directory should see at
 * a glance which files are the instance's own. */
#define REPLICA_SNAP_PREFIX "__snap__"

/* Copy buffer for streaming a file into or out of a generation. */
#define REPLICA_COPY_BYTES (64u * 1024u)

/*
 * Writes waiting on the log at once. One per connection is the shape the
 * transport already has -- a connection is served one request at a time
 * and is not read from while it owes bytes -- so this matches the
 * session's own bound, and a request over it is refused rather than
 * queued.
 */
#define REPLICA_MAX_PENDING DBS_MAX_INFLIGHT

/* How much of the log the pump reads per pass. */
#define REPLICA_APPLY_BYTES (256u * 1024u)

/*
 * Peer requests whose ANSWER has not been built yet.
 *
 * Nearly every message is answered inside the rn_handle that took it, so
 * nearly every entry here lives for the length of one call. A JOIN or a
 * LEAVE is the exception and the reason this is a table at all: its
 * answer is a fact about a CONFIG entry that does not exist yet, so the
 * node parks the requester and the reply arrives later -- when that
 * entry applies, or when this node stops leading. The conversation it
 * came in on has to outlive the call, or the answer is built and lost.
 *
 * Bigger than the node's own parking bay (RN_MAX_PENDING, 16), so the
 * two cannot disagree about who is waiting: the node settles every one
 * of its entries, and each settlement needs a conversation here to go
 * out on. The spare slots are the in-flight ordinary requests, which
 * come and go within a call.
 */
#define REPLICA_MAX_CONV 24

/*
 * One client's request, somewhere between taken and answered.
 *
 * TWO KINDS SHARE THIS TABLE, because they end the same way: an answer
 * that was not ready when the request arrived, delivered later through
 * replica_ready.
 *
 * A WRITE is waiting on the log. `last` is the index whose settlement
 * finishes the batch in flight; entries commit, apply and settle in
 * index order, so the last one standing in for all of them is not an
 * optimization -- an earlier entry of the same batch cannot survive a
 * truncation the later one did not.
 *
 * A READ (`barrier` non-zero) has already been PERFORMED and is waiting
 * on the proof that it may be shown: a quorum confirming this node still
 * leads. Executing before confirming is deliberate -- see
 * replica_submit -- so what is parked here is the finished answer.
 */
typedef struct {
    int      used;
    uint64_t client;
    uint64_t token;             /* dbs_step's */
    uint64_t barrier;           /* rn_read_barrier's; 0 = this is a write */
    uint64_t   *indices;        /* what the batch in flight committed at */
    dbuf       *results;        /* and what applying each one produced */
    dbs_result *view;           /* the same, in the shape dbs_step takes */
    uint32_t n, cap, at;
    /*
     * ONE ROUND, PROPOSED IN WAVES. `round` holds the whole command array
     * dbs_propose/dbs_step handed over and `total` how many commands it
     * has; `n` is how many have been APPENDED so far. A round bigger than
     * the node's await table used to be refused outright -- which made
     * updateMany over a large collection an operation that simply did not
     * work (-70, measured at 20,000 documents) -- so it goes out a wave at
     * a time instead, each wave settling before the next is appended.
     */
    dbuf     round;
    uint32_t total;
    /*
     * A WAVE IS DUE, and it is sent from the TICK rather than from the
     * settlement that finished the last one. On a member that commits
     * instantly -- a cluster of one, or any leader whose quorum is
     * quick -- proposing the next wave where the last one settled chains
     * the whole round inside a single call, and the poll loop never gets
     * back in: measured at 20,000 documents, 8 sockets of point reads
     * held 1% of their idle rate for four seconds. One wave per tick puts
     * the loop back between them.
     */
    int      wave_due;
    uint64_t last;
    uint32_t wave_from;         /* the first command of the wave in flight */
    /* Some entry of this request was kept, or may have been: it can no
     * longer be answered "it did not happen". */
    int      landed;
    int      done;              /* the answer is built and waiting */
    dbuf     answer;

    /*
     * AN OFFLOADED READ (readers.h): a reader thread is performing it, or
     * has. Such a read has TWO conditions before it can be answered, not
     * one, and `done` is set when both hold:
     *
     *   answered   the reader thread came back and its bytes are in
     *              `answer`
     *   barrier==0 the quorum settled the barrier (or there was nothing
     *              left to prove when it was parked)
     *
     * `read_seq` is how a completion finds its way back here, and it is a
     * number rather than a pointer or a slot index on purpose: a client
     * that hangs up mid-read has its pending released and the slot reused,
     * so both of those would land an answer on somebody else's request.
     * A seq that matches nothing means the client left.
     *
     * `stale` records that the barrier failed and `answer` already holds
     * the refusal, so the reader thread's answer -- which is correct, and
     * simply cannot be shown to be current -- is dropped when it arrives
     * rather than overwriting it.
     */
    int      offloaded;
    int      answered;
    int      stale;
    uint64_t read_seq;
    /*
     * A READ PARKED ON THE TERM'S FLOOR (submit_read): it arrived at a
     * fresh leader whose applied state does not yet cover what a
     * previous leader may have acknowledged (`lin_floor`), so it cannot
     * be performed yet -- and it must not be refused either, because the
     * window is one commit round wide and the old path served through it
     * by waiting on the barrier. So it waits like an offloaded read
     * does, request bytes kept, and the tick performs it the moment the
     * floor is covered; the barrier half is exactly the offloaded read's
     * two-condition machinery, reused whole.
     */
    dbuf     parked;
    uint64_t wait_floor;
    /* A `snapshot` request: answered once a generation covers this index. */
    uint64_t snap_floor;
} pending;

/*
 * One peer request, from the moment it arrives to the moment its answer
 * goes out.
 *
 * `mine` is the correlation id rn_handle was GIVEN, and it is minted
 * here rather than taken off the wire. Two peers -- or two joiners, both
 * of which send id 0, because a one-shot call to an address has nothing
 * to correlate against -- can perfectly well use the same id at the same
 * time, and a table keyed by theirs would answer one of them on the
 * other's socket. `theirs` is what goes back on the wire, because that
 * is what the sender is matching on.
 */
typedef struct {
    int      used;
    uint64_t mine;
    uint64_t theirs;
    uint64_t from;              /* the conversation, peers.h's */
} conversation;

/*
 * A snapshot between its two halves. What it is a snapshot OF was settled
 * when it began -- the index, who the members were, and how much of each
 * file counts -- and none of that moves while the bytes are copied.
 */
typedef struct {
    snapcopy *copy;
    uint64_t  gen, boundary, bterm;
    dbuf      config;           /* { live, members }, as the manifest has it */
    struct origin *from;        /* what each file is a copy of, in order */
    int       cancelled;
} snapjob;

/* Which live file the store's latest generation holds the beginning of, and
 * how many snapshots running that has been taken on trust. */
typedef struct origin {
    char      *name;            /* "db/file" */
    inst_ident id;
    int        known;
    int        age;
} origin;

struct replica {
    bj_ns     *ns;              /* borrowed */
    dbi       *inst;            /* borrowed */
    peers     *px;              /* borrowed; NULL is a group of one */
    root_state *rt;             /* borrowed; the directory listings */
    bj_io      log_io;          /* meaningful only while host_owns_log */
    dbuf       log_name;        /* the file the log was opened from */
    elog      *log;             /* mirror of rn_log once the node owns it */
    int        host_owns_log;   /* 0 after an adopt or a local compaction */
    raft_node *node;
    sst       *store;           /* owned; the snapshot store's policy */
    uint64_t   snap_every;      /* applied entries between snapshots; 0 = never */
    snapjob   *snap;            /* one begun and not yet committed, or NULL */
    origin    *origins;         /* by name; of the latest generation, if ours */
    uint32_t   n_origins;
    uint64_t   restoring;       /* the boundary of an install whose files are not
                                 * in place yet, or 0 (replica_adopt_begin) */
    snapcopy  *stage;           /* its files being copied; NULL is not being */
    uint64_t   snap_retry_at;   /* not before this, after one failed */
    uint64_t   applied;
    /*
     * The pump's high-water mark: the highest index HANDED OVER -- to
     * the writer thread, or applied right here when there is none (the
     * two stay equal on the inline path). Entries in (applied,
     * submitted] are inside the writer; applied itself only advances at
     * reap, in log order, which is what keeps rn_applied honest.
     */
    uint64_t   submitted;
    /*
     * The instance-level applied mark (server/applied.h): `mark` mirrors
     * what __applied__.bj holds; `mark_carries` says the mark is currently
     * the ONLY durable record of how far this instance applied -- set when
     * an instance-level dropDatabase applies (its apply destroys every
     * record its database held), cleared by any other normal apply (which
     * leaves a per-database record of its own). While it carries, the pump
     * stores r->applied into the mark each time it catches up -- so an
     * instance whose LAST entry is a drop remembers, across any number of
     * idle reboots, that it already replayed it.
     */
    uint64_t   mark;
    int        mark_carries;
    /*
     * THE STAGED-BUILD RESUMER. A createIndex round is driven by the
     * session of the leader that took it; when that leader dies, the
     * committed begin (and any committed chunks) survive on every member
     * and the DRIVER does not. Without a resumer the half-built index
     * dual-maintains forever, invisible: every write pays for it and no
     * query can ever use it. So a member that BECOMES leader scans its
     * instance for building indexes (`builds`, [{d, c, name}] rows) and
     * proposes chunk entries -- one per tick, the same pacing a wave
     * gets -- until each build's catalog state stops saying building.
     * The original client was already told write-lost by the leadership
     * change, exactly as a mid-round updateMany's would have been; the
     * INDEX still completes, because the log said it would.
     *
     * A stray chunk from a driver racing this one is benign by design:
     * chunks derive their range from the catalog's cursor and answer
     * {advanced: 0, done: 1} when there is nothing to do.
     */
    dbuf       builds;
    uint32_t   builds_n, builds_at;
    uint64_t   build_inflight;  /* the proposed chunk's index; 0 = none */
    int        was_leader;
    /*
     * THE LINEARIZABLE FLOOR OF THIS TERM: the log's last index at the
     * moment this member became leader. Every write a PREVIOUS leader
     * can have acknowledged is committed, therefore in this log
     * (leader completeness), therefore at or below this mark -- so once
     * `applied` covers it, everything any client was ever told about is
     * in this member's own applied state, and a linearizable read can be
     * served from state at or above ITS OWN ARRIVAL rather than from the
     * commit index's. The difference is the whole point of the writer
     * thread: a read no longer waits out the apply backlog of a write
     * burst it arrived in the middle of, because every entry in that
     * backlog is one nobody has been told about yet -- acknowledgements
     * are built from apply results, on this thread, so ack'd implies
     * applied HERE. The barrier still supplies the other half (nobody
     * newer is leader), unchanged.
     */
    uint64_t   lin_floor;
    int        builds_scan_due; /* leading, but not yet caught up enough to scan */
    uint32_t   index_chunk;     /* chunk size for resumed builds (--index-chunk) */

    uint64_t   rnd;             /* the election-timeout draw's state */
    int        tick_ms;         /* the clock slice, derived from the heartbeat */
    uint64_t   self_id;
    uint64_t   next_corr;       /* inbound ids, minted here */
    uint64_t   config_index;    /* the CONFIG entry in force */
    int        said_no_snapshot;
    int        said_no_conversation;
    int        said_no_address;
    int        said_snap_failed;
    int        snap_owed;       /* the log starts past the last snapshot */
    conversation conv[REPLICA_MAX_CONV];
    pending    waiting[REPLICA_MAX_PENDING];
    /* The client waiting on a transferLeadership, if any: the node owns
     * the transfer itself (rn_transfer), this is only where its answer
     * goes. NULL when nobody asked -- or the asker hung up, in which
     * case leadership moves anyway and the answer has nowhere to go,
     * exactly like a proposer's (replica_drop_client). */
    pending   *transfer_waiter;

    /*
     * READ ROUTING. `read_threads` is how many reader threads were asked
     * for; `read_min_docs` is the collection size below which no read is
     * long enough to be worth moving (db_session.h's dbs_read_is_long).
     *
     * The two counters are how a test -- and an operator -- sees the
     * routing decision without measuring time. Reported by `ping`, beside
     * the log's bounds and for the same reason: a decision nobody can
     * observe is a decision nobody can check.
     *
     * The decision is only ASKED when read_threads > 0. Sizing a read
     * costs a collection resolve and a dc_explain, and a server that was
     * never asked for reader threads must pay exactly what it paid
     * before -- so with the default of 0, this whole mechanism is a
     * comparison against zero.
     */
    int        read_threads;
    int64_t    read_min_docs;
    uint64_t   reads_long;      /* judged worth moving off this thread */
    uint64_t   reads_short;     /* judged cheaper to answer here */
    /* The threads themselves, and the ids that pair a completion with the
     * request that is waiting for it. NULL when none were asked for, or
     * when this target has no threads at all. */
    rdpool    *readers;
    uint64_t   next_read_seq;   /* 1, 2, 3, ... never reused */
    uint64_t   reads_moved;     /* actually handed to a reader thread */
    /*
     * THE WRITER THREAD (server/writer.h): the thread that owns
     * dbi_apply, so a burst of committed entries stops being a burst of
     * documents written with nothing else served in between. NULL means
     * every apply runs inline on this thread, byte for byte as it always
     * did -- the default on wasm, and what --write-thread 0 asks for.
     *
     * The handoff is currently SYNCHRONOUS -- apply_entry submits one
     * entry, waits for it, and reaps it -- which moves the ownership
     * without moving the schedule: the loop still applies-then-serves in
     * exactly today's order, so every semantic downstream (settlements,
     * read floors, halt handling, the mark) is untouched while the split
     * itself soaks. The asynchronous pump, published-root views and the
     * boundary pause layer on top of this, in that order.
     */
    wrpool    *writer;
    /*
     * The LOOP's half of the event hint (writer.h's wr_events): raised
     * when something applied or replayed ON THIS THREAD may have queued
     * change events -- a barrier entry, a watch resume inside a propose.
     * Either half up means the transport's stream drain has work;
     * both are re-armed together under the drain's pause.
     */
    int        events_hint;
    /*
     * THE DRAIN, COUNTED -- because the drain is the correctness argument
     * for offloading reads at all, and a soak proves it only by failing to
     * crash. Racing finds a MISSING barrier approximately never, so these
     * make "the wait was reached" a fact a test can assert instead of a
     * property it hopes to have exercised.
     *
     * `drain_waits` counts destructive operations that found a reader
     * inside a view and had to wait; `drained_reads` counts how many reads
     * those waits were for. A destructive operation on an idle server moves
     * neither, which is correct and is why the first is not simply "times
     * the drain was called".
     */
    uint64_t   drain_waits;
    uint64_t   drained_reads;
    /*
     * And the INSTALL subset of those two, which is not the same case at a
     * different scale. A drop or a compact unmakes one collection's files
     * and usually has a client's request behind it; adopting a snapshot
     * closes the entire instance and arrives as a committed entry on a
     * member nobody is writing to. A soak that drained a thousand drops
     * and no installs has not covered the second, and without these two
     * counters it would look as though it had.
     */
    uint64_t   install_drains;
    uint64_t   install_drained_reads;
};

/* The pump lives below the snapshot machinery, which needs its drained
 * form (snap_begin's boundary argument says why); the role bookkeeping
 * lives beside the resumer, and the read path -- defined earlier -- has
 * to notice a mid-pass leadership arrival too. */
static int apply_caught_up(replica *r);
static int refuse(const replica *r, int code, dbuf *out);
static int snapshot_answer_latest(replica *r, dbuf *out);
static void note_role(replica *r);
static void stage_drop(replica *r);

static conversation *conv_open(replica *r, uint64_t theirs, uint64_t from) {
    for (int i = 0; i < REPLICA_MAX_CONV; i++) {
        if (r->conv[i].used) continue;
        r->conv[i].used = 1;
        r->conv[i].mine = ++r->next_corr;
        r->conv[i].theirs = theirs;
        r->conv[i].from = from;
        return &r->conv[i];
    }
    return NULL;
}

static conversation *conv_find(replica *r, uint64_t mine) {
    for (int i = 0; i < REPLICA_MAX_CONV; i++)
        if (r->conv[i].used && r->conv[i].mine == mine) return &r->conv[i];
    return NULL;
}

static void conv_close(conversation *c) { memset(c, 0, sizeof *c); }

/*
 * A DIFFERENT election timeout per member.
 *
 * raft_node.h takes `random01` as an argument rather than drawing one --
 * a node that reads its own random source is one the simulator cannot
 * replay, and test/native/raft_sim.c depends on it. So the draw is the host's, and it has to be a real draw:
 * three members that all pass 0.5 arm the same deadline, campaign in the
 * same millisecond, split the vote, and do it again. A group of one
 * never noticed, which is exactly why this arrived with the peers.
 *
 * xorshift64*, seeded from the node id and the clock it started on.
 * Nothing here is secret -- what is needed is that two members disagree,
 * not that nobody can predict them -- and a clock in the TRANSPORT is
 * already allowed (server/main.c says why; db.h keeps them out of the
 * engine, and nothing below this file learns what time it is).
 */
static double rnd01(replica *r) {
    uint64_t x = r->rnd;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    r->rnd = x;
    return (double)((x * 0x2545F4914F6CDD1DULL) >> 11) / 9007199254740992.0;
}

static void pending_release(pending *p) {
    for (uint32_t i = 0; i < p->cap; i++) dbuf_free(&p->results[i]);
    free(p->results);
    free(p->view);
    free(p->indices);
    dbuf_free(&p->answer);
    dbuf_free(&p->round);
    dbuf_free(&p->parked);
    memset(p, 0, sizeof *p);
}

/*
 * The request waiting on `index`, and where to put what applying it
 * produces. NULL when nobody local proposed it -- a follower's entries,
 * or a leader's whose client has gone.
 */
static pending *pending_for_index(replica *r, uint64_t index, dbuf **into) {
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->done || p->barrier) continue;
        for (uint32_t k = 0; k < p->n; k++) {
            if (p->indices[k] != index) continue;
            p->at = k;
            p->results[k].len = 0;
            *into = &p->results[k];
            return p;
        }
    }
    return NULL;
}

/* The write whose wave in flight holds `index`. A wave is one append, so
 * its indices are a run. */
static pending *pending_find(replica *r, uint64_t index) {
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (p->used && !p->done && !p->barrier && p->token && p->wave_from < p->n &&
            index >= p->indices[p->wave_from] && index <= p->last)
            return p;
    }
    return NULL;
}

/* ---- the member set -----------------------------------------------------
 *
 * ONE OWNER. The set, the voter list and the addresses are all the
 * node's -- rn_adopted is where they are written down, normalized once,
 * and everything here reads them back rather than keeping a copy. A
 * second address book would disagree with the log the first time a
 * member moved, and the disagreement would be invisible: a member with a
 * stale address is a member that silently never receives an entry.
 */

/* The `members` ARRAY inside the adopted set: the records themselves. */
static int flush_out(replica *r);

static const uint8_t *members_of(const replica *r, uint32_t *len) {
    uint32_t alen = 0;
    const uint8_t *adopted = rn_adopted(r->node, &alen);
    *len = 0;
    if (!adopted) return NULL;
    const uint8_t *ms; size_t mslen; int found = 0;
    if (obj_get_field(adopted, alen, (const uint8_t *)"members", 7,
                      &ms, &mslen, &found) != BJ_OK || !found) return NULL;
    *len = (uint32_t)mslen;
    return ms;
}

static uint64_t record_id(const uint8_t *rec, uint32_t len) {
    const uint8_t *v; uint32_t vlen;
    if (rmsg_record_field(rec, len, "id", &v, &vlen) != BJ_OK || !v) return 0;
    cur c = { v, vlen, 0 };
    uint64_t id = 0;
    return read_u64(&c, &id) == BJ_OK ? id : 0;
}

/* The host and port a record carries, if it carries both. */
static int record_address(const uint8_t *rec, uint32_t len,
                          char *host, size_t cap, int *port) {
    const uint8_t *v; uint32_t vlen;
    if (rmsg_record_field(rec, len, "host", &v, &vlen) != BJ_OK || !v) return -1;
    cur hc = { v, vlen, 0 };
    const uint8_t *s; uint32_t slen;
    if (take_string(&hc, &s, &slen) != BJ_OK || (size_t)slen >= cap) return -1;
    memcpy(host, s, slen);
    host[slen] = '\0';

    if (rmsg_record_field(rec, len, "port", &v, &vlen) != BJ_OK || !v) return -1;
    cur pc = { v, vlen, 0 };
    uint64_t p = 0;
    if (read_u64(&pc, &p) != BJ_OK || !p || p > 65535) return -1;
    *port = (int)p;
    return 0;
}

/*
 * The transport's address table, made to say what the member set says.
 *
 * This is the step whose absence is silent. A member added by a CONFIG
 * entry that the transport has no address for is a member the leader
 * cannot reach: peers_request answers "not a member here", the node is
 * told the request failed, and the picture from outside is a follower
 * that is simply always behind.
 */
static int sync_peers(replica *r) {
    if (!r->px) return BJ_OK;
    uint32_t mlen = 0;
    const uint8_t *ms = members_of(r, &mlen);
    if (!ms) return BJ_OK;

    uint64_t named[PEERS_MAX + 1];
    uint32_t n_named = 0;
    cur c = { ms, mlen, 0 };
    uint32_t count = 0;
    if (array_begin(&c, &count) != BJ_OK) return RAFT_ERR_MEMBER;

    int e = BJ_OK;
    for (uint32_t i = 0; i < count && !e; i++) {
        size_t start = c.pos;
        if (skip_value(&c) != BJ_OK) return RAFT_ERR_MEMBER;
        const uint8_t *rec = c.d + start;
        uint32_t rlen = (uint32_t)(c.pos - start);
        uint64_t id = record_id(rec, rlen);
        if (!id || id == r->self_id) continue;
        if (n_named < sizeof named / sizeof named[0]) named[n_named++] = id;

        char host[PEERS_HOST_MAX];
        int port = 0;
        if (record_address(rec, rlen, host, sizeof host, &port) != 0) {
            /* A member nothing can reach. Not fatal -- the rest of the
             * cluster still works -- but never silent, because from the
             * outside it is indistinguishable from a slow follower. */
            if (!r->said_no_address) {
                r->said_no_address = 1;
                fprintf(stderr, "replica: member %llu has no address in the log;"
                                " nothing can replicate to it\n",
                        (unsigned long long)id);
                fflush(stderr);
            }
            continue;
        }
        e = peers_set(r->px, id, host, port);
        if (e) {
            /*
             * The transport holds fewer members than the node will
             * accept (PEERS_MAX bounds a pollfd array; rn_max_peers is
             * larger), so a set that fits there can still not fit here.
             * It reaches the apply pump as an error and halts this
             * member -- which is the only honest answer to a committed
             * entry it cannot carry out -- so it says which member it
             * ran out of room at rather than only that it stopped.
             */
            fprintf(stderr, "replica: no room for member %llu: this build holds"
                            " %d other members\n",
                    (unsigned long long)id, PEERS_MAX);
            fflush(stderr);
        }
    }

    /* And nobody the set does not name. A departed member left behind
     * here is a socket redialled forever. */
    for (uint32_t i = 0; !e && i < peers_count(r->px); ) {
        uint64_t id = peers_id_at(r->px, i);
        int keep = 0;
        for (uint32_t k = 0; k < n_named; k++) if (named[k] == id) { keep = 1; break; }
        if (keep) { i++; continue; }
        e = peers_remove(r->px, id);   /* it compacts: do not advance */
    }
    return e;
}

/* Whether the set in force still counts this node -- read off the
 * node's own normalized voter list rather than re-derived, which is the
 * same rule the addresses follow. */
static int self_is_voter(const replica *r) {
    uint32_t alen = 0;
    const uint8_t *adopted = rn_adopted(r->node, &alen);
    if (!adopted) return 1;
    const uint8_t *vs; size_t vslen; int found = 0;
    if (obj_get_field(adopted, alen, (const uint8_t *)"voters", 6,
                      &vs, &vslen, &found) != BJ_OK || !found) return 1;
    cur c = { vs, vslen, 0 };
    uint32_t n = 0;
    if (array_begin(&c, &n) != BJ_OK) return 1;
    for (uint32_t i = 0; i < n; i++) {
        uint64_t id = 0;
        if (read_u64(&c, &id) != BJ_OK) return 1;
        if (id == r->self_id) return 1;
    }
    return 0;
}

/*
 * A CONFIG entry taking effect: `{ members: [records] }`.
 *
 * A set the node REFUSES (malformed, or larger than this build holds)
 * reaches the apply pump as an error, and the pump halts on it. That is
 * the honest answer rather than a lenient one: every replica refuses the
 * same entry for the same reason, so the cluster stops together instead
 * of one member quietly replicating to a different membership than the
 * rest. rn_change_membership refuses such a set where a caller is still
 * standing, so reaching here means it arrived some other way.
 */
static int adopt_config(replica *r, const uint8_t *payload, uint32_t len,
                        uint64_t index) {
    const uint8_t *ms; size_t mslen; int found = 0;
    if (obj_get_field(payload, len, (const uint8_t *)"members", 7,
                      &ms, &mslen, &found) != BJ_OK || !found) return RAFT_ERR_MEMBER;
    int e = rn_set_members(r->node, ms, (uint32_t)mslen);
    if (e) return e;
    r->config_index = index;

    /*
     * Say that this entry COMMITTED before deciding whether we are still
     * one of the members it names. Membership takes effect at APPLY
     * here, and a follower holding the entry keeps the old set until it
     * learns the entry committed -- which only the leader can tell it.
     *
     * A leader applying its OWN removal used to step down first and
     * replicate second (at the call site below, under a
     * replica_is_leader guard that the step-down had just falsified), so
     * the second half never ran: it left carrying the commit index. The
     * survivors kept a configuration that still listed the departed
     * leader, and where that configuration's quorum needed it -- the
     * two-voter shrink, the commonest shape there is -- they could not
     * elect anyone to tell them otherwise. The group was lost, not slow,
     * while the caller of the leave had been told it succeeded, because
     * it had: the entry committed. Raft's "the leader steps down once
     * C_new is committed" describes the moment AFTER the cluster has
     * been told.
     *
     * Against the peer table as it stands -- the set BEFORE this change,
     * since sync_peers has not run yet -- which is what we want twice
     * over: it is a superset of the new members, so a member this entry
     * REMOVES also hears that it committed, applies its own removal, and
     * stops campaigning against a cluster that has moved on.
     */
    if (rn_role(r->node) == RAFT_LEADER && r->px)
        for (uint32_t i = 0; i < peers_count(r->px); i++)
            rn_replicate(r->node, peers_id_at(r->px, i));

    /*
     * Applied our own removal, or our own demotion to learner. A node
     * that goes on leading a cluster it is not in would be counting a
     * vote nobody else counts.
     */
    if (!self_is_voter(r) && rn_role(r->node) != RAFT_FOLLOWER)
        rn_step_down(r->node, elog_current_term(r->log), rnd01(r));
    return sync_peers(r);
}

static int latest_boundary(const replica *r, dbuf *latest, uint64_t *index, uint64_t *term);

/*
 * The set as of the snapshot the log starts at: what stands in for every
 * CONFIG entry compacted away. A generation written before manifests
 * recorded it has none, and then there is nothing to tell a member whose
 * list went missing from one that never had another -- so it says so.
 */
static int adopt_from_snapshot(replica *r) {
    dbuf latest = {0}, founded = {0};
    int has = 0;
    uint64_t at = 0, end = 0, eterm = 0;
    int e = founded_load(r->ns, &at, &founded);
    if (e == BJ_ERR_STATE) {
        fprintf(stderr, "nisaba: refusing to start: this directory was started from a backup,"
                        " and the record of its members (%s) cannot be read. Restore the"
                        " backup again.\n", FOUNDED_FILE);
        fflush(stderr);
        e = REPLICA_REFUSED;
    }
    if (!e) e = latest_boundary(r, &latest, &end, &eterm);
    /* The snapshot is still the backup this cluster was started from, and
     * the members it names are another cluster's. */
    if (!e && at && at >= end) {
        e = rn_set_members(r->node, founded.data, (uint32_t)founded.len);
        if (!e) { r->config_index = at; r->snap_owed = 1; }
        dbuf_free(&founded);
        dbuf_free(&latest);
        return e;
    }
    dbuf_free(&founded);
    latest.len = 0;
    if (!e) e = sst_latest(r->store, &latest, &has);
    if (!e && has) {
        const uint8_t *cfg, *ms, *v; size_t clen, mlen, vlen; int found = 0;
        uint64_t boundary = 0;
        if (!obj_get_field(latest.data, latest.len, (const uint8_t *)"lastIncludedIndex", 17,
                           &v, &vlen, &found) && found) {
            cur vc = { v, vlen, 0 };
            (void)read_u64(&vc, &boundary);
        }
        found = 0;
        if (!obj_get_field(latest.data, latest.len, (const uint8_t *)"config", 6,
                           &cfg, &clen, &found) && found) {
            found = 0;
            if (obj_get_field(cfg, clen, (const uint8_t *)"members", 7, &ms, &mlen, &found))
                found = 0;
        }
        if (found) {
            e = rn_set_members(r->node, ms, (uint32_t)mlen);
            if (!e) r->config_index = boundary;
        } else {
            fprintf(stderr, "nisaba: the snapshot at index %llu predates recorded membership;"
                            " unless the log names the members, this node goes by its own"
                            " --peer list\n", (unsigned long long)boundary);
            fflush(stderr);
        }
    }
    dbuf_free(&latest);
    return e;
}

/*
 * The last CONFIG entry in the log, adopted over whatever argv said.
 *
 * THE LOG IS THE TRUTH AND ARGV IS A BOOTSTRAP. Once membership is
 * written down, a member restarted with a stale --peer list must not
 * overwrite what the cluster agreed -- and a member that joined has no
 * --peer list at all, so its own log is the only place its cluster is
 * described.
 *
 * The newest one only if this member KNOWS it committed. Changes serialize,
 * so every CONFIG but the last is proof that the one before it committed;
 * the last is proof of nothing, and a member that adopted it anyway would
 * keep it after a new leader had overwritten it. The pump adopts it when it
 * commits, as it does on a member that never restarted. The state machine's
 * floor counts as knowledge too: only committed entries are applied.
 *
 * Unless there is nothing older to go by. A member that joined is started
 * again with no --peer, so its bootstrap set is itself, and falling back on
 * that would make it a cluster of one. The newest entry it has, committed
 * or not, is a better account of its cluster than that.
 */
static int adopt_from_log(replica *r) {
    int e = adopt_from_snapshot(r);
    if (e) return e;
    uint64_t last = elog_last_index(r->log);
    uint64_t found = 0, newest = 0;
    uint64_t sure = dbi_applied_floor(r->inst);
    if (elog_commit_index(r->log) > sure) sure = elog_commit_index(r->log);
    for (uint64_t i = elog_base_index(r->log) + 1; i <= last; i++) {
        uint64_t term = 0;
        int type = 0;
        const uint8_t *p = NULL;
        size_t plen = 0;
        if (elog_get(r->log, i, &term, &type, &p, &plen) != BJ_OK) return BJ_ERR_STATE;
        if (type != EL_CONFIG) continue;
        if (newest) found = newest;
        newest = i;
        if (i <= sure) found = i;
    }
    if (!found && newest && !r->config_index) {
        uint32_t mlen = 0, count = 0;
        const uint8_t *ms = members_of(r, &mlen);
        cur c = { ms, mlen, 0 };
        if (ms && !array_begin(&c, &count) && count == 1) found = newest;
    }
    if (!found) return BJ_OK;

    uint64_t term = 0;
    int type = 0;
    const uint8_t *p = NULL;
    size_t plen = 0;
    e = elog_get(r->log, found, &term, &type, &p, &plen);
    if (e) return e;
    /* The log owns that pointer only until the next operation on the
     * log, and adopting is not one -- but nothing downstream promises
     * that, so it is copied. */
    dbuf payload = {0};
    e = dbuf_put(&payload, p, plen);
    if (!e) e = adopt_config(r, payload.data, (uint32_t)payload.len, found);
    dbuf_free(&payload);
    return e;
}

/*
 * A learner the node says has caught up: the same set with that one
 * record's voting flag lifted.
 *
 * THE DECISION IS NOT HERE. The node raised the effect, on match index,
 * and it raises it again on the next successful append while the peer is
 * still a learner -- so a moment when the change cannot be made (another
 * one in flight, leadership just lost) needs no retry of its own. This
 * only carries out what was decided, which is why it can only ever WIDEN
 * the electorate, and only with a replica proven current.
 *
 * Explicitly voting:true rather than dropping the key: raft_members_merge
 * fills an absent field from the record it already knows, so an omission
 * would re-inherit the voting:false being lifted.
 */
static int promote(replica *r, uint64_t peer) {
    if (!replica_is_leader(r) || rn_config_in_flight(r->node)) return BJ_OK;
    uint32_t mlen = 0;
    const uint8_t *ms = members_of(r, &mlen);
    if (!ms) return BJ_OK;

    bj_builder *b = bj_builder_new();
    if (!b) return BJ_ERR_OOM;
    cur c = { ms, mlen, 0 };
    uint32_t count = 0;
    int e = array_begin(&c, &count);
    if (!e) e = bj_begin_array(b);
    for (uint32_t i = 0; i < count && !e; i++) {
        size_t start = c.pos;
        if (skip_value(&c) != BJ_OK) { e = RAFT_ERR_MEMBER; break; }
        const uint8_t *rec = c.d + start;
        uint32_t rlen = (uint32_t)(c.pos - start);
        e = record_id(rec, rlen) == peer ? rmsg_record_with_voting(rec, rlen, 1, b)
                                         : bj_put_raw(b, rec, rlen);
    }
    if (!e) e = bj_end_array(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t len = 0;
        const uint8_t *d = bj_builder_data(b, &len);
        uint64_t at = 0;
        e = d ? rn_change_membership(r->node, d, (uint32_t)len, &at) : BJ_ERR_STATE;
    }
    bj_builder_free(b);
    /* Busy, or no longer the leader: both are "not now", and the node
     * will say so again while it still holds. */
    if (e == RAFT_ERR_BUSY || e == BJ_ERR_STATE) e = BJ_OK;
    return e;
}

/* ---- opening ------------------------------------------------------------ */

/* One member record: { id, host?, port? }. The address goes in because
 * the log is where a cluster's shape is written down (raft_core.h says
 * so) -- a separate address book would be a second copy of it, and the
 * two would disagree the first time a member moved. */
static int put_member(bj_builder *b, uint64_t id, const char *host, int port) {
    int e = bj_begin_object(b);
    if (!e) e = bj_put_key(b, (const uint8_t *)"id", 2);
    if (!e) e = bj_put_int(b, (int64_t)id);
    if (host && port > 0) {
        if (!e) e = bj_put_key(b, (const uint8_t *)"host", 4);
        if (!e) e = bj_put_string(b, (const uint8_t *)host, (uint32_t)strlen(host));
        if (!e) e = bj_put_key(b, (const uint8_t *)"port", 4);
        if (!e) e = bj_put_int(b, port);
    }
    if (!e) e = bj_end_object(b);
    return e;
}

/*
 * The log, read the way a resumed change stream needs it (db_session.h's
 * dbs_log): the base below which entries are gone, the applied floor
 * replay may run to, and one entry's command for one database. The
 * replica owns the log and the instance hands these to every database it
 * opens -- the session decides what to replay, this side only delivers
 * the bytes, which is the same split as everywhere else.
 */
static uint64_t log_base(void *ctx)  { return elog_base_index(((replica *)ctx)->log); }
static uint64_t log_floor(void *ctx) { return ((replica *)ctx)->applied; }

static int log_entry(void *ctx, const char *db, size_t db_len, uint64_t index,
                     dbuf *cmd) {
    replica *r = (replica *)ctx;
    uint64_t term = 0;
    int type = 0;
    const uint8_t *p = NULL;
    size_t plen = 0;
    int e = elog_get(r->log, index, &term, &type, &p, &plen);
    if (e) return e;
    if (type != EL_NORMAL) return BJ_OK;   /* config, no-op: no command */
    const uint8_t *c = NULL; size_t clen = 0;
    e = dbi_entry_cmd(p, (uint32_t)plen, db, db_len, &c, &clen);
    if (e || !c) return e;
    /* Copied out: the log owns `p` and it dies on the next log call. */
    return dbuf_put(cmd, c, clen);
}

/* ---- snapshots: local compaction, and the log-naming rule ---------------
 *
 * See replica.h's header. Everything below is the HOST half of the
 * snapshot story: the node already serves an install from a committed
 * generation and adopts one it receives (raft_node.h); what nothing did
 * until here was MAKE a generation, which is the act that bounds the
 * log and arms all of it.
 */

/* Copy `src` to `dst` through the namespace, checksumming and counting
 * as it goes -- the same chunked walk rn_adopt's restore makes. */
static int copy_file(bj_ns *ns, const char *src, uint32_t src_len,
                     const char *dst, uint32_t dst_len,
                     uint64_t *size_out, uint32_t *crc_out) {
    bj_io in, dout;
    int e = ns->open(ns->ctx, src, src_len, 0, &in);
    if (e) return e;
    e = ns->open(ns->ctx, dst, dst_len, BJ_NS_CREATE | BJ_NS_TRUNC, &dout);
    if (e) { if (in.close) in.close(in.ctx); return e; }
    uint8_t *buf = (uint8_t *)malloc(REPLICA_COPY_BYTES);
    if (!buf) e = BJ_ERR_OOM;
    uint64_t total = in.size(in.ctx), at = 0;
    uint32_t crc = 0;
    while (!e && at < total) {
        uint32_t want = (uint32_t)((total - at > REPLICA_COPY_BYTES)
                                       ? REPLICA_COPY_BYTES : (total - at));
        int64_t got = in.read(in.ctx, at, buf, want);
        if (got <= 0) { e = got < 0 ? (int)got : BJ_ERR_EOF; break; }
        crc = bjfile_crc32(crc, buf, (size_t)got);
        e = dout.write(dout.ctx, at, buf, (uint32_t)got);
        at += (uint64_t)got;
    }
    free(buf);
    /* Durable before anything depends on it: a generation file still in
     * a buffer is a snapshot the next crash does not have. */
    if (!e && dout.sync) e = dout.sync(dout.ctx);
    if (dout.close) dout.close(dout.ctx);
    if (in.close) in.close(in.ctx);
    if (!e) { *size_out = total; *crc_out = crc; }
    return e;
}

/* Remove every NUL-separated name in `plan`, best-effort: a name that
 * fails to unlink is swept at the next open, and nothing adopted can be
 * lost by failing to delete what superseded it. */
/* An install's files, while they are copied and before they are renamed. */
#define STAGE_PREFIX "__stage__-"

static void remove_all(bj_ns *ns, const uint8_t *plan, size_t len) {
    for (size_t at = 0; at < len; ) {
        size_t end = at;
        while (end < len && plan[end] != '\0') end++;
        if (end > at) ns->remove(ns->ctx, (const char *)plan + at, (uint32_t)(end - at));
        at = end + 1;
    }
}

/*
 * Compact the log through `boundary` into the store's paired log for
 * `gen`: a fresh log based at the boundary, carrying the suffix and the
 * hard state forward, made durable, then handed to the node -- which
 * takes ownership, exactly as it does for an install's rebased log.
 */
static int compact_log_into(replica *r, uint64_t gen, uint64_t boundary,
                            uint64_t bterm) {
    dbuf name = {0};
    int e = sst_log_name(r->store, gen, &name);
    if (e) { dbuf_free(&name); return e; }
    bj_io io;
    e = r->ns->open(r->ns->ctx, (const char *)name.data, (uint32_t)name.len,
                    BJ_NS_CREATE | BJ_NS_TRUNC, &io);
    dbuf_free(&name);
    if (e) return e;
    /* Entries commit and apply in index order, so what a pending write is
     * waiting on is either at or below the boundary (settled, by definition
     * of applied) or carried forward here, indexes unchanged. */
    elog *fresh = NULL;
    e = rn_rebase_log(r->log, &io, boundary, bterm, &fresh);
    if (!e && r->ns->sync) e = r->ns->sync(r->ns->ctx);
    if (e) {
        elog_free(fresh);
        if (io.close) io.close(io.ctx);
        return e;
    }

    elog *old = NULL;
    rn_swap_log(r->node, fresh, &io, &old);
    if (old) {
        /* The node handed back the log we lent it; the fresh one is its
         * own now, io and all. */
        elog_free(old);
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
        memset(&r->log_io, 0, sizeof r->log_io);
    }
    r->log = fresh;
    r->host_owns_log = 0;
    return BJ_OK;
}

/* Is this the one kind of database file that is rewritten in place? */
static int is_journal(const uint8_t *name, size_t len) {
    static const char tail[] = "-journal.bj";
    const size_t n = sizeof tail - 1;
    return len >= n && memcmp(name + len - n, tail, n) == 0;
}

/* ---- what the last snapshot already has of each file --------------------- */

/* After so many snapshots on trust a file is compared whole with its copy
 * again, and copied afresh if they differ. It is what finds a copy that has
 * gone bad on the disk: sharing it would otherwise pass the damage on for as
 * long as the file lived. */
#define REPLICA_TRUST_MAX 16

static void origins_free(origin *o, uint32_t n) {
    for (uint32_t i = 0; o && i < n; i++) free(o[i].name);
    free(o);
}
static void origins_forget(replica *r) {
    origins_free(r->origins, r->n_origins);
    r->origins = NULL;
    r->n_origins = 0;
}
static int origin_cmp(const void *a, const void *b) {
    return strcmp(((const origin *)a)->name, ((const origin *)b)->name);
}

/* One file of the latest generation: its live name, and its copy's. */
typedef struct {
    const uint8_t *role, *live;
    uint32_t role_len, live_len;
    uint64_t size, crc;
} heldfile;

static int span_cmp(const uint8_t *a, uint32_t an, const uint8_t *b, uint32_t bn) {
    int c = memcmp(a, b, an < bn ? an : bn);
    return c ? c : (an > bn) - (an < bn);
}
static int held_by_role(const void *a, const void *b) {
    const heldfile *x = (const heldfile *)a, *y = (const heldfile *)b;
    return span_cmp(x->role, x->role_len, y->role, y->role_len);
}
static int held_by_live(const void *a, const void *b) {
    const heldfile *x = (const heldfile *)a, *y = (const heldfile *)b;
    return span_cmp(x->live, x->live_len, y->live, y->live_len);
}

/* A field of a manifest's record: a string, or a number. */
static int rec_text(const uint8_t *o, size_t len, const char *key,
                    const uint8_t **s, uint32_t *slen) {
    const uint8_t *v; size_t vlen; int f = 0;
    if (obj_get_field(o, len, (const uint8_t *)key, (uint32_t)strlen(key), &v, &vlen, &f) || !f)
        return SST_ERR_MANIFEST;
    cur c = { v, vlen, 0 };
    return take_string(&c, s, slen) ? SST_ERR_MANIFEST : BJ_OK;
}
static int rec_u64(const uint8_t *o, size_t len, const char *key, uint64_t *out) {
    const uint8_t *v; size_t vlen; int f = 0;
    if (obj_get_field(o, len, (const uint8_t *)key, (uint32_t)strlen(key), &v, &vlen, &f) || !f)
        return SST_ERR_MANIFEST;
    cur c = { v, vlen, 0 };
    return read_u64(&c, out) ? SST_ERR_MANIFEST : BJ_OK;
}

/*
 * The latest generation's files, sorted by live name. `latest` holds the
 * bytes they point into. None is a perfectly good answer: whatever is wrong
 * with the last snapshot, the next one is only slower for it.
 */
static heldfile *held_files(replica *r, dbuf *latest, uint32_t *count) {
    int has = 0, f = 0;
    *count = 0;
    if (sst_latest(r->store, latest, &has) || !has) return NULL;
    const uint8_t *files, *config, *live; size_t flen, clen, llen;
    if (obj_get_field(latest->data, latest->len, (const uint8_t *)"files", 5, &files, &flen, &f) ||
        !f ||
        obj_get_field(latest->data, latest->len, (const uint8_t *)"config", 6, &config, &clen, &f) ||
        !f ||
        obj_get_field(config, clen, (const uint8_t *)"live", 4, &live, &llen, &f) || !f) return NULL;
    cur c = { files, flen, 0 }, lc = { live, llen, 0 };
    uint32_t n = 0, nl = 0, kept = 0;
    if (array_begin(&c, &n) || !n || n > RN_MAX_SNAP_FILES || array_begin(&lc, &nl)) return NULL;
    heldfile *h = (heldfile *)calloc(n, sizeof *h);
    if (!h) return NULL;
    for (uint32_t i = 0; i < n; i++) {
        const uint8_t *o = c.d + c.pos;
        const size_t start = c.pos;
        if (skip_value(&c) || rec_text(o, c.pos - start, "role", &h[i].role, &h[i].role_len) ||
            rec_u64(o, c.pos - start, "size", &h[i].size) ||
            rec_u64(o, c.pos - start, "crc", &h[i].crc)) { free(h); return NULL; }
    }
    qsort(h, n, sizeof *h, held_by_role);
    for (uint32_t i = 0; i < nl; i++) {
        const uint8_t *o = lc.d + lc.pos;
        const size_t start = lc.pos;
        heldfile key = {0};
        const uint8_t *name; uint32_t name_len;
        if (skip_value(&lc) || rec_text(o, lc.pos - start, "role", &key.role, &key.role_len) ||
            rec_text(o, lc.pos - start, "name", &name, &name_len)) { free(h); return NULL; }
        heldfile *at = (heldfile *)bsearch(&key, h, n, sizeof *h, held_by_role);
        if (at) { at->live = name; at->live_len = name_len; }
    }
    for (uint32_t i = 0; i < n; i++) if (h[i].live) h[kept++] = h[i];
    qsort(h, kept, sizeof *h, held_by_live);
    *count = kept;
    return h;
}

/* Note which file `live` is, and offer its copy in the last snapshot. *has
 * is whether there is one. */
static int snap_base(replica *r, const heldfile *held, uint32_t nheld, const dbuf *live,
                     origin *o, dbuf *base_name, sc_base *base, int *has) {
    *has = 0;
    o->name = (char *)malloc(live->len + 1);
    if (!o->name) return BJ_ERR_OOM;
    memcpy(o->name, live->data, live->len);
    o->name[live->len] = '\0';
    o->known = instns_ident(r->ns, o->name, (uint32_t)live->len, &o->id);

    heldfile key = { .live = live->data, .live_len = (uint32_t)live->len };
    const heldfile *h = nheld ? (const heldfile *)bsearch(&key, held, nheld, sizeof *held,
                                                          held_by_live) : NULL;
    if (!h) return BJ_OK;
    base_name->len = 0;
    int e = sst_data_name(r->store, sst_latest_gen(r->store), (const char *)h->role,
                          h->role_len, base_name);
    if (e) return e;
    const origin *was = r->n_origins
        ? (const origin *)bsearch(o, r->origins, r->n_origins, sizeof *was, origin_cmp) : NULL;
    const int trusted = was && was->known && o->known && was->age < REPLICA_TRUST_MAX &&
                        memcmp(&was->id, &o->id, sizeof o->id) == 0;
    o->age = trusted ? was->age + 1 : 0;
    *base = (sc_base){ (const char *)base_name->data, (uint32_t)base_name->len,
                       h->size, (uint32_t)h->crc, trusted };
    *has = 1;
    return BJ_OK;
}

/* Hand one live file to the copy: as much of it as there is now. */
static int snap_add(replica *r, snapcopy *copy, const dbuf *live, const dbuf *gen_name,
                    const sc_base *base) {
    bj_io io;
    int e = r->ns->open(r->ns->ctx, (const char *)live->data, (uint32_t)live->len, 0, &io);
    if (e) return e;
    const uint64_t size = io.size(io.ctx);
    /* A collection's name may itself end like a journal's, so one that is
     * too big to be a journal is copied as the data file it is. */
    if (!is_journal(live->data, live->len) || size > (1u << 20))
        return sc_add(copy, &io, size, (const char *)gen_name->data, (uint32_t)gen_name->len,
                      base);
    uint8_t *bytes = (uint8_t *)malloc(size ? (size_t)size : 1);
    if (!bytes) e = BJ_ERR_OOM;
    if (!e && io.read(io.ctx, 0, bytes, (uint32_t)size) != (int64_t)size) e = BJ_ERR_EOF;
    if (io.close) io.close(io.ctx);
    if (!e) e = sc_add_bytes(copy, bytes, (uint32_t)size,
                             (const char *)gen_name->data, (uint32_t)gen_name->len);
    free(bytes);
    return e;
}

/* Let go of a snapshot, committed or not. One that was not leaves files no
 * manifest names, which go now rather than at the next open. */
static void snap_drop(replica *r, int committed) {
    snapjob *j = r->snap;
    if (!j) return;
    r->snap = NULL;
    rn_hold_gen(r->node, 0);
    if (!committed) sc_abandon(j->copy);
    origins_free(j->from, j->copy ? sc_count(j->copy) : 0);
    sc_free(j->copy);
    dbuf_free(&j->config);
    free(j);
}

/*
 * The first half of a local snapshot, and the only part that needs the
 * engine still: settle what it is a snapshot of. Every database's files are
 * opened and measured at the applied boundary, and the copying -- which is
 * all of the time a snapshot takes -- goes on behind the writes that follow
 * (snapcopy.h says why that is safe).
 *
 * It used to copy here, between turns of the loop, and a leader with 50 MB
 * to copy was silent for longer than an election timeout.
 */
static int snap_begin(replica *r) {
    /*
     * The writer drained first, results delivered: the boundary is
     * r->applied, the generation is the FILES, and the two must be the
     * same statement -- an entry applied to the files but not yet
     * counted in the boundary would be replayed onto the restored state,
     * and an $inc replayed is an $inc counted twice.
     */
    int e = apply_caught_up(r);
    if (e) return e;
    snapjob *j = (snapjob *)calloc(1, sizeof *j);
    if (!j) return BJ_ERR_OOM;
    r->snap = j;
    j->boundary = r->applied;
    j->gen = sst_next_gen(r->store);
    j->copy = sc_new(r->ns, instns_link);
    j->from = (origin *)calloc(RN_MAX_SNAP_FILES, sizeof *j->from);
    dbuf latest = {0}, base_name = {0};
    uint32_t nheld = 0;
    heldfile *held = held_files(r, &latest, &nheld);
    bj_builder *cfg = bj_builder_new();
    dbuf dbs = {0}, names = {0}, gen_name = {0}, live_name = {0};
    if (!j->copy || !j->from || !cfg) e = BJ_ERR_OOM;
    if (!e) e = elog_term_at(r->log, j->boundary, &j->bterm);
    if (!e) e = dbi_list(r->inst, &dbs);

    /* config: { live: [...], members: [...] } -- the map from roles back to
     * the names the database opens, which is what an adoption (here or on a
     * peer that was sent this generation) restores by; and who the members
     * are, because the CONFIG entry that said so is about to be compacted
     * away and a restart has nowhere else to read it. */
    if (!e) e = bj_begin_object(cfg);
    if (!e) e = bj_put_key(cfg, (const uint8_t *)"live", 4);
    if (!e) e = bj_begin_array(cfg);
    cur c = { dbs.data, dbs.len, 0 };
    uint32_t ndb = 0;
    if (!e) e = array_begin(&c, &ndb);
    for (uint32_t i = 0; !e && i < ndb; i++) {
        const uint8_t *dn; uint32_t dlen;
        e = take_string(&c, &dn, &dlen);
        if (e) break;
        names.len = 0;
        e = root_list_files(r->rt, (const char *)dn, dlen, &names);
        for (size_t at = 0; !e && at < names.len; ) {
            size_t end = at;
            while (end < names.len && names.data[end] != '\0') end++;
            if (end == at) { at = end + 1; continue; }
            /* The node's transfer works over a fixed array of files
             * (RN_MAX_SNAP_FILES); a generation it could never serve is
             * refused here, whole, rather than committed and stuck. */
            if (sc_count(j->copy) >= RN_MAX_SNAP_FILES) { e = RAFT_ERR_CAPACITY; break; }
            char role[16];
            int rlen = snprintf(role, sizeof role, "f%u", sc_count(j->copy));
            gen_name.len = live_name.len = 0;
            e = sst_data_name(r->store, j->gen, role, (uint32_t)rlen, &gen_name);
            if (!e) e = dbuf_put(&live_name, dn, dlen);
            if (!e) e = dbuf_put(&live_name, (const uint8_t *)"/", 1);
            if (!e) e = dbuf_put(&live_name, names.data + at, end - at);
            sc_base base;
            int shares = 0;
            origin *o = &j->from[sc_count(j->copy)];
            if (!e) e = snap_base(r, held, nheld, &live_name, o, &base_name, &base, &shares);
            if (!e) e = snap_add(r, j->copy, &live_name, &gen_name, shares ? &base : NULL);
            if (e) { free(o->name); o->name = NULL; }
            if (!e) e = bj_begin_object(cfg);
            if (!e) e = bj_put_key(cfg, (const uint8_t *)"role", 4);
            if (!e) e = bj_put_string(cfg, (const uint8_t *)role, (uint32_t)rlen);
            if (!e) e = bj_put_key(cfg, (const uint8_t *)"name", 4);
            if (!e) e = bj_put_string(cfg, live_name.data, (uint32_t)live_name.len);
            if (!e) e = bj_end_object(cfg);
            at = end + 1;
        }
    }
    if (!e) e = bj_end_array(cfg);
    uint32_t mlen = 0;
    const uint8_t *ms = members_of(r, &mlen);
    if (!e && ms) e = bj_put_key(cfg, (const uint8_t *)"members", 7);
    if (!e && ms) e = bj_put_raw(cfg, ms, mlen);
    if (!e) e = bj_end_object(cfg);
    if (!e) {
        size_t n = 0;
        const uint8_t *d = bj_builder_data(cfg, &n);
        e = d ? dbuf_put(&j->config, d, n) : BJ_ERR_STATE;
    }
    bj_builder_free(cfg);
    dbuf_free(&dbs); dbuf_free(&names); dbuf_free(&gen_name); dbuf_free(&live_name);
    free(held); dbuf_free(&latest); dbuf_free(&base_name);

    if (!e) e = sc_start(j->copy);
    if (e) { snap_drop(r, 0); return e; }
    rn_hold_gen(r->node, j->gen);
    return BJ_OK;
}

/*
 * The second half, once the bytes are down: the manifest commits at the
 * boundary the copy was begun at, the log is compacted through it -- the
 * entries applied since are above it and are carried over -- and everything
 * superseded is swept. A failure before the manifest leaves a generation
 * that never existed, and the log untouched.
 */
static int snap_commit(replica *r) {
    snapjob *j = r->snap;
    const uint32_t nfiles = sc_count(j->copy);
    bj_builder *files = bj_builder_new();
    if (!files) return BJ_ERR_OOM;
    int e = bj_begin_array(files);
    for (uint32_t i = 0; !e && i < nfiles; i++) {
        char role[16];
        int rlen = snprintf(role, sizeof role, "f%u", i);
        uint32_t nlen;
        const char *name = sc_name(j->copy, i, &nlen);
        e = bj_begin_object(files);
        if (!e) e = bj_put_key(files, (const uint8_t *)"role", 4);
        if (!e) e = bj_put_string(files, (const uint8_t *)role, (uint32_t)rlen);
        if (!e) e = bj_put_key(files, (const uint8_t *)"name", 4);
        if (!e) e = bj_put_string(files, (const uint8_t *)name, nlen);
        if (!e) e = bj_put_key(files, (const uint8_t *)"size", 4);
        if (!e) e = bj_put_int(files, (int64_t)sc_size(j->copy, i));
        if (!e) e = bj_put_key(files, (const uint8_t *)"crc", 3);
        if (!e) e = bj_put_int(files, (int64_t)sc_crc(j->copy, i));
        if (!e) e = bj_end_object(files);
    }
    if (!e) e = bj_end_array(files);
    dbuf manifest = {0}, mname = {0}, sweep = {0};
    if (!e) {
        size_t flen = 0;
        const uint8_t *fd = bj_builder_data(files, &flen);
        e = fd ? sst_manifest_encode(j->boundary, j->bterm, j->config.data,
                                     (uint32_t)j->config.len, fd, (uint32_t)flen, &manifest)
               : BJ_ERR_OOM;
    }
    bj_builder_free(files);

    /* Writing the manifest IS the commit. */
    if (!e) e = sst_manifest_name(r->store, j->gen, &mname);
    if (!e) {
        bj_io io;
        e = r->ns->open(r->ns->ctx, (const char *)mname.data, (uint32_t)mname.len,
                        BJ_NS_CREATE | BJ_NS_TRUNC, &io);
        if (!e) {
            e = io.write(io.ctx, 0, manifest.data, (uint32_t)manifest.len);
            if (!e && io.sync) e = io.sync(io.ctx);
            if (io.close) io.close(io.ctx);
            if (!e && r->ns->sync) e = r->ns->sync(r->ns->ctx);
            /* Not committed, whatever reached the disk of it. */
            if (e) r->ns->remove(r->ns->ctx, (const char *)mname.data, (uint32_t)mname.len);
        }
    }
    if (!e) e = sst_adopt_committed(r->store, j->gen, manifest.data,
                                    (uint32_t)manifest.len, &sweep);
    const uint64_t gen = j->gen, boundary = j->boundary, bterm = j->bterm;
    const uint64_t written = sc_written(j->copy);
    if (!e) {
        r->snap_owed = 0;
        origins_forget(r);
        r->origins = j->from;
        r->n_origins = nfiles;
        j->from = NULL;
        qsort(r->origins, nfiles, sizeof *r->origins, origin_cmp);
    }
    snap_drop(r, !e);

    /* The log, through the boundary. After this line the old entries are
     * the store's business, and a resume from below the boundary is
     * -68 -- which until this file existed was a rule nothing could
     * reach. */
    if (!e) e = compact_log_into(r, gen, boundary, bterm);

    if (!e) {
        /* Superseded: the previous generation's files, every older store
         * log, and the legacy log the store's now replaces. */
        remove_all(r->ns, sweep.data, sweep.len);
        r->ns->remove(r->ns->ctx, REPLICA_WAL, (uint32_t)strlen(REPLICA_WAL));
        dbuf listing = {0}, keep = {0}, prune = {0};
        if (root_list_files(r->rt, NULL, 0, &listing) == BJ_OK &&
            sst_log_name(r->store, gen, &keep) == BJ_OK &&
            sst_prune_logs_plan(r->store, listing.data, (uint32_t)listing.len,
                                (const char *)keep.data, (uint32_t)keep.len,
                                &prune) == BJ_OK) {
            remove_all(r->ns, prune.data, prune.len);
        }
        dbuf_free(&listing); dbuf_free(&keep); dbuf_free(&prune);
        fprintf(stderr, "nisaba: snapshot %llu at index %llu (%u files, %llu bytes"
                " written); log compacted\n", (unsigned long long)gen,
                (unsigned long long)boundary, nfiles, (unsigned long long)written);
        fflush(stderr);
    }
    dbuf_free(&manifest); dbuf_free(&mname); dbuf_free(&sweep);
    return e;
}

/* How much a member with no threads copies between turns of its loop, and
 * how long one that failed waits before it tries again. */
#define REPLICA_SNAP_SLICE (1024u * 1024u)
#define REPLICA_SNAP_RETRY_MS 5000

/* Is the state machine about to be replaced from outside? */
static int snap_overtaken(const replica *r) {
    return r->restoring || rn_adopt_pending(r->node) || rn_installing(r->node);
}

/* Every `snapshot` request that is still waiting, answered with `code`. */
static int snap_refuse_waiters(replica *r, int code) {
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->done || !p->snap_floor) continue;
        p->answer.len = 0;
        int e = refuse(r, code, &p->answer);
        if (e) return e;
        p->done = 1;
    }
    return BJ_OK;
}

/*
 * Once a tick: move a snapshot along, and begin one that is due.
 *
 * WHEN is this side's to decide, matching every other policy in this
 * repository -- the engine runs no timers. Enough APPLIED entries since the
 * log's base, or somebody asking. A failure says so once rather than every
 * time, and keeps trying: a full disk that empties should not need a
 * restart to notice.
 */
static int snap_pump(replica *r, uint64_t now) {
    int se = BJ_OK;
    if (r->snap) {
        /* An install replaces the state this one is of. Its number is
         * lower than the install's, so it must not commit afterwards. */
        if (!r->snap->cancelled &&
            (snap_overtaken(r) || sst_latest_gen(r->store) >= r->snap->gen ||
             elog_base_index(r->log) >= r->snap->boundary)) {
            r->snap->cancelled = 1;
            sc_cancel(r->snap->copy);
        }
        sc_step(r->snap->copy, REPLICA_SNAP_SLICE);
        int rc = 0;
        if (sc_done(r->snap->copy, &rc)) {
            if (r->snap->cancelled) snap_drop(r, 0);
            else if (rc) { snap_drop(r, 0); se = rc; }
            else se = snap_commit(r);
            if (!se) r->said_snap_failed = 0;
        }
    }
    if (snap_overtaken(r)) return snap_refuse_waiters(r, DC_ERR_NOT_CURRENT);

    int wanted = (r->snap_every || r->snap_owed) && now >= r->snap_retry_at &&
                 r->applied > elog_base_index(r->log) &&
                 (r->snap_owed ||
                  r->applied - elog_base_index(r->log) >= r->snap_every);
    for (int i = 0; !se && i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->done || !p->snap_floor) continue;
        if (elog_base_index(r->log) < p->snap_floor || !sst_has_latest(r->store)) {
            wanted = 1;
            continue;
        }
        p->answer.len = 0;
        int e = snapshot_answer_latest(r, &p->answer);
        if (e) return e;
        p->done = 1;
    }
    if (!se && wanted && !r->snap) se = snap_begin(r);
    if (!se) return BJ_OK;

    r->snap_retry_at = now + REPLICA_SNAP_RETRY_MS;
    if (!r->said_snap_failed) {
        r->said_snap_failed = 1;
        fprintf(stderr, "replica: snapshot failed: %s\n", dc_strerror(se));
        fflush(stderr);
    }
    return snap_refuse_waiters(r, se);
}

/* Scan the root for the store's generations and adopt the newest valid
 * one -- the plan/open/execute trampoline snapstore.h describes, walked
 * here with synchronous opens. A store with nothing to adopt is the
 * normal state of a member that has never compacted. */
static int store_scan_adopt(replica *r) {
    dbuf listing = {0};
    int e = root_list_files(r->rt, NULL, 0, &listing);
    if (!e) e = sst_scan(r->store, listing.data, (uint32_t)listing.len);
    if (e) { dbuf_free(&listing); return e; }

    uint32_t nc = sst_candidate_count(r->store);
    for (uint32_t i = 0; i < nc; i++) {
        uint32_t mlen = 0;
        const char *mname = sst_candidate_manifest(r->store, i, &mlen);
        if (!mname) continue;
        bj_io io;
        if (r->ns->open(r->ns->ctx, mname, mlen, 0, &io)) continue;
        uint64_t sz = io.size(io.ctx);
        uint8_t *bytes = (sz > 0 && sz < (16u << 20)) ? (uint8_t *)malloc((size_t)sz) : NULL;
        int ok = bytes && io.read(io.ctx, 0, bytes, (uint32_t)sz) == (int64_t)sz;
        if (io.close) io.close(io.ctx);
        int te = ok ? sst_try_manifest(r->store, i, bytes, (uint32_t)sz) : SST_ERR_MANIFEST;
        uint32_t np = te == BJ_OK ? sst_pending_count(r->store) : 0;
        if (te != BJ_OK || np > RN_MAX_SNAP_FILES) { free(bytes); continue; }
        double *sizes = (double *)malloc((np ? np : 1) * sizeof *sizes);
        uint64_t *want = (uint64_t *)malloc((np ? np : 1) * sizeof *want);
        /* A crash while a later snapshot was being added to this one's files
         * left them longer than they were: not damage, and not a reason to
         * pass the generation over (snapcopy.h). */
        const int known = want && sc_manifest_sizes(bytes, (uint32_t)sz, want, np) == (int64_t)np;
        free(bytes);
        if (!sizes) { free(want); dbuf_free(&listing); return BJ_ERR_OOM; }
        for (uint32_t k = 0; k < np; k++) {
            uint32_t nlen = 0;
            const char *pn = sst_pending_name(r->store, k, &nlen);
            bj_io fio;
            sizes[k] = -1;
            if (pn && r->ns->open(r->ns->ctx, pn, nlen, 0, &fio) == BJ_OK) {
                if (known) (void)sc_trim(&fio, want[k]);
                sizes[k] = (double)fio.size(fio.ctx);
                if (fio.close) fio.close(fio.ctx);
            }
        }
        const int ce = sst_confirm(r->store, sizes, np);
        free(sizes);
        free(want);
        if (ce == BJ_OK) break;
    }
    dbuf_free(&listing);
    return BJ_OK;
}

/* The log-naming rule: the store's newest log that OPENS -- a crash
 * mid-compaction leaves a torn newest file, and its predecessor is only
 * ever deleted once a successor is durable -- and the legacy __wal__.bj
 * when the store offers none. */
static int open_best_log(replica *r) {
    dbuf listing = {0}, cands = {0};
    int e = root_list_files(r->rt, NULL, 0, &listing);
    if (!e) e = sst_log_candidates(r->store, listing.data, (uint32_t)listing.len, &cands);
    dbuf_free(&listing);
    if (e) { dbuf_free(&cands); return e; }

    for (size_t at = 0; at < cands.len && !r->log; ) {
        size_t end = at;
        while (end < cands.len && cands.data[end] != '\0') end++;
        if (end > at) {
            bj_io io;
            if (r->ns->open(r->ns->ctx, (const char *)cands.data + at,
                            (uint32_t)(end - at), 0, &io) == BJ_OK) {
                elog *lg = io.size(io.ctx) > 0 ? elog_open(&io) : NULL;
                if (lg) {
                    r->log_name.len = 0;
                    (void)dbuf_put(&r->log_name, cands.data + at, end - at);
                    r->log = lg;
                    r->log_io = io;
                    r->host_owns_log = 1;
                } else if (io.close) {
                    io.close(io.ctx);
                }
            }
        }
        at = end + 1;
    }
    dbuf_free(&cands);
    if (r->log) return BJ_OK;
    r->log_name.len = 0;
    e = dbuf_put(&r->log_name, (const uint8_t *)REPLICA_WAL, strlen(REPLICA_WAL));
    if (e) return e;

    /* An empty file is a new log; anything else is one to recover. Both
     * are entrylog.h's call, not this file's guess about its format. */
    e = r->ns->open(r->ns->ctx, REPLICA_WAL, (uint32_t)strlen(REPLICA_WAL),
                    BJ_NS_CREATE, &r->log_io);
    if (e) return e;
    r->log = rn_first_log(&r->log_io);
    if (!r->log) {
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
        return BJ_ERR_STATE;
    }
    r->host_owns_log = 1;
    return BJ_OK;
}

/*
 * How many live files a generation would restore. Zero means restoring it
 * would change nothing -- which matters because the "live files cannot be
 * replayed onto" test below is satisfied by an EMPTY instance too (nothing
 * left to record a floor), and an empty instance beside an empty generation
 * is not a fault. Without this, such a member would restore nothing, log
 * that it had, and do it again on every boot.
 */
static int live_file_count(const dbuf *latest, uint32_t *out) {
    *out = 0;
    const uint8_t *config; size_t clen; int f = 0;
    int e = obj_get_field(latest->data, latest->len, (const uint8_t *)"config", 6,
                          &config, &clen, &f);
    if (e || !f) return SST_ERR_MANIFEST;
    const uint8_t *live; size_t llen;
    e = obj_get_field(config, clen, (const uint8_t *)"live", 4, &live, &llen, &f);
    if (e || !f) return SST_ERR_MANIFEST;
    cur c = { live, llen, 0 };
    uint32_t count = 0;
    if (array_begin(&c, &count)) return SST_ERR_MANIFEST;
    *out = count;
    return BJ_OK;
}

/* Copy each of the adopted generation's files onto the live name its
 * config.live maps it to. The node has its own copy of this walk
 * (raft_node.c's live_each); this one exists because a restore at
 * STARTUP runs before there is a node to ask. */
static int restore_live_files(replica *r, const dbuf *latest) {
    uint64_t gen = sst_latest_gen(r->store);
    const uint8_t *config; size_t clen; int f = 0;
    int e = obj_get_field(latest->data, latest->len, (const uint8_t *)"config", 6,
                          &config, &clen, &f);
    if (e || !f) return SST_ERR_MANIFEST;
    const uint8_t *live; size_t llen;
    e = obj_get_field(config, clen, (const uint8_t *)"live", 4, &live, &llen, &f);
    if (e || !f) return SST_ERR_MANIFEST;
    cur c = { live, llen, 0 };
    uint32_t count = 0;
    if (array_begin(&c, &count)) return SST_ERR_MANIFEST;
    for (uint32_t i = 0; i < count; i++) {
        size_t start = c.pos;
        if (skip_value(&c)) return SST_ERR_MANIFEST;
        const uint8_t *nv; size_t nlen; int nf = 0;
        if (obj_get_field(c.d + start, c.pos - start, (const uint8_t *)"name", 4,
                          &nv, &nlen, &nf) || !nf) return SST_ERR_MANIFEST;
        cur nc = { nv, nlen, 0 };
        const uint8_t *s; uint32_t slen;
        if (take_string(&nc, &s, &slen)) return SST_ERR_MANIFEST;
        /* The generation file for this entry is named by ROLE; read it
         * back the same way. */
        const uint8_t *rv; size_t rlen2; int rf = 0;
        if (obj_get_field(c.d + start, c.pos - start, (const uint8_t *)"role", 4,
                          &rv, &rlen2, &rf) || !rf) return SST_ERR_MANIFEST;
        cur rc = { rv, rlen2, 0 };
        const uint8_t *rs; uint32_t rslen;
        if (take_string(&rc, &rs, &rslen)) return SST_ERR_MANIFEST;
        dbuf gname = {0};
        e = sst_data_name(r->store, gen, (const char *)rs, rslen, &gname);
        if (!e) {
            uint64_t sz; uint32_t crc;
            e = copy_file(r->ns, (const char *)gname.data, (uint32_t)gname.len,
                          (const char *)s, slen, &sz, &crc);
        }
        dbuf_free(&gname);
        if (e) return e;
    }
    return BJ_OK;
}

/* Half-restored, and the generation it was being restored from is gone or
 * older than the log: there is no state here to serve, nor one to build. */
static int restore_lost(void) {
    fprintf(stderr, "nisaba: refusing to start: a restore was interrupted (%s) and the"
                    " snapshot it was copying can no longer be read, so the databases here"
                    " are incomplete. Put the snapshot back, or empty this directory and"
                    " join the cluster again.\n", RESTORING_FILE);
    fflush(stderr);
    return REPLICA_REFUSED;
}

/* Where the latest generation ends: 0 when there is none. The record itself
 * is left in `latest`. */
static int latest_boundary(const replica *r, dbuf *latest, uint64_t *index, uint64_t *term) {
    int has = 0;
    *index = *term = 0;
    int e = sst_latest(r->store, latest, &has);
    if (e || !has) return e;
    const uint8_t *v; size_t vlen; int f = 0;
    if (!obj_get_field(latest->data, latest->len,
                       (const uint8_t *)"lastIncludedIndex", 17, &v, &vlen, &f) && f) {
        cur vc = { v, vlen, 0 };
        (void)read_u64(&vc, index);
    }
    if (!obj_get_field(latest->data, latest->len,
                       (const uint8_t *)"lastIncludedTerm", 16, &v, &vlen, &f) && f) {
        cur vc = { v, vlen, 0 };
        (void)read_u64(&vc, term);
    }
    return BJ_OK;
}

/* How far the databases say they have got, by their own records or by the
 * instance's (applied.h). */
static uint64_t files_applied(const replica *r) {
    uint64_t floor = dbi_applied_floor(r->inst), mark = 0;
    if (applied_mark_load(r->ns, &mark) == BJ_OK && mark > floor) floor = mark;
    return floor;
}

/*
 * A committed generation whose boundary is past the log's base is an
 * adoption that never finished: an install (or a local compaction)
 * crashed between its manifest committing and its log moving. Restoring
 * is safe in both cases -- the generation is the state at its boundary,
 * and any live progress past it is replayed from the log's suffix by
 * the ordinary recovery the apply pump runs (replay from the applied
 * floor is exact; db_wal.h's contract). The log is then moved to the
 * boundary exactly as the adoption would have (rn_rebase_log).
 */
static int restore_if_unusable(replica *r) {
    const int resuming = restoring_present(r->ns);
    if (!sst_has_latest(r->store)) return resuming ? restore_lost() : BJ_OK;
    dbuf latest = {0};
    uint64_t boundary = 0, bterm = 0;
    int e = latest_boundary(r, &latest, &boundary, &bterm);
    if (e) { dbuf_free(&latest); return e; }
    const uint64_t base = elog_base_index(r->log);
    if (resuming && (!boundary || boundary < base)) {
        dbuf_free(&latest);
        return restore_lost();
    }
    if (!boundary) { dbuf_free(&latest); return BJ_OK; }

    /*
     * REASON ONE: an adoption that never finished. A committed generation
     * whose boundary is PAST the log's base means the manifest committed and
     * the log never moved -- so the live files are behind a state that has
     * already been promised, and the generation is that state.
     */
    const int unfinished = boundary > base;

    /* Unless the files are past the log's END and the generation too. An
     * adoption leaves the log it was replacing, and nothing is applied that
     * is not in the log, so this is a log that has been lost. The files are
     * the newest state there is: reconcile_lost_log has them. */
    if (unfinished && !resuming) {
        const uint64_t at = files_applied(r);
        if (at > elog_last_index(r->log) && at > boundary) {
            dbuf_free(&latest);
            return BJ_OK;
        }
    }

    /*
     * REASON TWO: the live files cannot be replayed onto AT ALL.
     *
     * The replay floor is a max over what the surviving structures record,
     * and a drop can delete the structure that recorded the highest -- a
     * dropDatabase takes a whole directory, catalog included, so nothing
     * inside the instance is left to remember. Below the log's base that is
     * not a replay plan: the entries in between are compacted away, so
     * resuming at the base means resuming AHEAD of what the files contain,
     * and the first entry naming what the drop removed cannot apply. -37,
     * which is possible divergence, so the member halts -- deterministically,
     * on every later boot. Measured: four boots, all halted, after nothing
     * worse than a drop and a restart.
     *
     * The line below this used to raise `applied` to the base and carry on,
     * on the reasoning that "the snapshot the base came from IS the state at
     * the base". That is true of the SNAPSHOT and was being asserted of the
     * LIVE FILES, which had moved past the base and then lost the record of
     * it. Restoring makes the sentence true by construction rather than by
     * assumption: the generation at the boundary genuinely is that state, and
     * the log's suffix -- which begins exactly there -- replays the rest,
     * including the drop that started this.
     *
     * Only when the generation is AT the base. A generation older than the
     * base would restore a state the log can no longer carry forward, which
     * loses every entry in between -- so that case is left to halt, loudly
     * and with its files intact, rather than quietly discarding committed
     * data.
     */
    uint64_t floor = 0;
    int unaccountable = 0;
    if (!unfinished && boundary == base && base > 0) {
        /* Nothing to restore is not a fault: an empty instance reports a
         * floor of zero honestly, and beside an empty generation there is
         * no difference to reconcile. */
        uint32_t live_files = 0;
        if (live_file_count(&latest, &live_files) == BJ_OK && live_files > 0) {
            /* Opens each database to read what it recorded and closes what it
             * opened; safe here only because it runs BEFORE the restore
             * replaces those files, which is the same reason the whole
             * reconciliation happens before any database is held open. */
            floor = dbi_applied_floor(r->inst);
            /* The instance mark ends the restore-on-every-boot recurrence,
             * under the same guard the boot floor applies: only a mark
             * covering the WHOLE log proves the suffix was already
             * replayed; anything partial must keep the restore net, or a
             * post-drop crash would replay into state a drop removed and
             * halt with the net cut (applied.h). */
            uint64_t mark = 0;
            if (applied_mark_load(r->ns, &mark) == BJ_OK &&
                mark >= elog_last_index(r->log) && mark > floor)
                floor = mark;
            unaccountable = floor < base;
        }
    }

    /*
     * REASON THREE: a restore for either of those was itself interrupted
     * (applied.h's RESTORING_FILE). Asked last and trusted over the floor,
     * which a half-copied instance answers wrongly.
     */
    if (!unfinished && !unaccountable && !resuming) { dbuf_free(&latest); return BJ_OK; }

    if (unfinished) {
        fprintf(stderr, "nisaba: restoring snapshot at index %llu (an adoption did not"
                        " finish before the last crash)\n",
                (unsigned long long)boundary);
    } else if (resuming) {
        fprintf(stderr, "nisaba: restoring snapshot at index %llu (an earlier restore"
                        " was interrupted)\n",
                (unsigned long long)boundary);
    } else {
        fprintf(stderr, "nisaba: restoring snapshot at index %llu: the live files"
                        " account for only %llu and the log starts at %llu, so there"
                        " is nothing to replay the difference from\n",
                (unsigned long long)boundary, (unsigned long long)floor,
                (unsigned long long)base);
    }
    fflush(stderr);

    /* Stale files that the generation does not restore -- a journal left
     * behind would rewind a restored file on the next recovery. Every
     * current database file goes; the copies below bring back the ones
     * the snapshot holds. */
    e = restoring_begin(r->ns);
    dbuf dbs = {0};
    if (!e) e = dbi_list(r->inst, &dbs);
    if (!e) {
        cur c = { dbs.data, dbs.len, 0 };
        uint32_t ndb = 0;
        if (!array_begin(&c, &ndb)) {
            dbuf names = {0}, victim = {0};
            for (uint32_t i = 0; !e && i < ndb; i++) {
                const uint8_t *dn; uint32_t dlen;
                if (take_string(&c, &dn, &dlen)) break;
                names.len = 0;
                if (root_list_files(r->rt, (const char *)dn, dlen, &names)) continue;
                for (size_t at = 0; at < names.len; ) {
                    size_t end = at;
                    while (end < names.len && names.data[end] != '\0') end++;
                    if (end > at) {
                        victim.len = 0;
                        if (!dbuf_put(&victim, dn, dlen) &&
                            !dbuf_put(&victim, (const uint8_t *)"/", 1) &&
                            !dbuf_put(&victim, names.data + at, end - at)) {
                            r->ns->remove(r->ns->ctx, (const char *)victim.data,
                                          (uint32_t)victim.len);
                        }
                    }
                    at = end + 1;
                }
            }
            dbuf_free(&names);
            dbuf_free(&victim);
        }
    }
    dbuf_free(&dbs);

    if (!e) e = restore_live_files(r, &latest);
    dbuf_free(&latest);
    if (e) return e;

    if (unfinished) {
        /* And finish it: the log this generation is paired with, carrying
         * whatever of the old one the snapshot agrees with. Leaving the old
         * log in use would leave startup_sweep to delete it, since the one
         * name that keeps is this generation's. */
        dbuf name = {0};
        e = sst_log_name(r->store, sst_latest_gen(r->store), &name);
        bj_io io;
        if (!e) e = r->ns->open(r->ns->ctx, (const char *)name.data,
                                (uint32_t)name.len, BJ_NS_CREATE | BJ_NS_TRUNC, &io);
        dbuf_free(&name);
        if (e) return e;
        elog *fresh = NULL;
        e = rn_rebase_log(r->log, &io, boundary, bterm, &fresh);
        if (!e && r->ns->sync) e = r->ns->sync(r->ns->ctx);
        if (e) {
            elog_free(fresh);
            if (io.close) io.close(io.ctx);
            return e;
        }
        elog_free(r->log);
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
        r->log = fresh;
        r->log_io = io;
        r->host_owns_log = 1;
    }

    /* The names as well as the bytes, and only then is it over. */
    dbs = (dbuf){0};
    e = dbi_list(r->inst, &dbs);
    cur c = { dbs.data, dbs.len, 0 };
    uint32_t ndb = 0;
    if (!e) e = array_begin(&c, &ndb);
    for (uint32_t i = 0; !e && i < ndb; i++) {
        const uint8_t *dn; uint32_t dlen;
        e = take_string(&c, &dn, &dlen);
        if (!e) e = root_sync_db(r->rt, (const char *)dn, dlen);
    }
    dbuf_free(&dbs);
    if (!e && r->ns->sync) e = r->ns->sync(r->ns->ctx);
    if (!e) e = restoring_end(r->ns);
    return e;
}

/* A log being written to take the place of one that was lost. */
#define REBASED_FILE "__rebased__.bj"

/*
 * THE FILES ARE AHEAD OF THE LOG. Nothing is applied before it is logged, so
 * the log these files were written through is gone: deleted, or left behind
 * when a database was moved here.
 *
 * It cannot be let stand. A new log numbers its entries from 1, and an entry
 * at or below what the files record is one the pump takes for applied: the
 * writes would be logged, committed and never performed, and their clients
 * never answered, until the log had caught up.
 *
 * A server on its own has nobody to disagree with, so its log starts where
 * its files are. Not if the log holds writes: those are later than whatever
 * was lost, and dropping them is not this function's to decide. Nor in a
 * cluster, where the others hold the log, and what these files are is
 * something no member can check.
 */
static int reconcile_lost_log(replica *r) {
    const uint64_t at = files_applied(r), last = elog_last_index(r->log);
    if (at <= last) return BJ_OK;

    uint32_t mlen = 0, count = 0;
    const uint8_t *ms = members_of(r, &mlen);
    cur c = { ms, mlen, 0 };
    if (!ms || array_begin(&c, &count)) return BJ_ERR_STATE;
    if (count != 1) {
        fprintf(stderr, "nisaba: refusing to start: the databases here have applied entry"
                        " %llu and the log ends at %llu, so this member's log has been"
                        " lost. Empty this directory and join the cluster again; to start"
                        " a new cluster from these databases, start one member on its own"
                        " and join the others to it.\n",
                (unsigned long long)at, (unsigned long long)last);
        fflush(stderr);
        return REPLICA_REFUSED;
    }
    dbuf name = {0};
    int e = sst_has_latest(r->store)
                ? sst_log_name(r->store, sst_latest_gen(r->store), &name)
                : dbuf_put(&name, r->log_name.data, r->log_name.len);
    for (uint64_t i = elog_base_index(r->log) + 1; !e && i <= last; i++) {
        uint64_t term = 0;
        int type = 0;
        const uint8_t *p = NULL;
        size_t plen = 0;
        e = elog_get(r->log, i, &term, &type, &p, &plen);
        if (e || type != EL_NORMAL) continue;
        fprintf(stderr, "nisaba: refusing to start: the databases here have applied entry"
                        " %llu and the log ends at %llu, so it is not the log they were"
                        " written through, and it holds writes they do not have. Put the"
                        " right log back, or move this one (%.*s) out of the directory to"
                        " go on without those writes.\n",
                (unsigned long long)at, (unsigned long long)last,
                (int)r->log_name.len, (const char *)r->log_name.data);
        fflush(stderr);
        e = REPLICA_REFUSED;
    }

    /* Written whole beside the log and then renamed over it, so a crash
     * leaves this to be done again or done. */
    const uint32_t tmp_len = (uint32_t)strlen(REBASED_FILE);
    elog *fresh = NULL, *old = NULL;
    bj_io io;
    if (!e) e = r->ns->open(r->ns->ctx, REBASED_FILE, tmp_len, BJ_NS_CREATE | BJ_NS_TRUNC, &io);
    if (!e) {
        const uint64_t term = elog_current_term(r->log);
        e = rn_rebase_log(r->log, &io, at, term ? term : 1, &fresh);
        elog_free(fresh);
        fresh = NULL;
        if (io.close) io.close(io.ctx);
    }
    if (!e) e = instns_rename(r->ns, REBASED_FILE, tmp_len,
                              (const char *)name.data, (uint32_t)name.len);
    if (!e && r->ns->sync) e = r->ns->sync(r->ns->ctx);
    if (!e) e = r->ns->open(r->ns->ctx, (const char *)name.data, (uint32_t)name.len, 0, &io);
    if (!e && !(fresh = elog_open(&io))) {
        if (io.close) io.close(io.ctx);
        e = BJ_ERR_STATE;
    }
    dbuf_free(&name);
    if (e) return e;
    rn_swap_log(r->node, fresh, &io, &old);
    elog_free(old);
    if (r->log_io.close) r->log_io.close(r->log_io.ctx);
    memset(&r->log_io, 0, sizeof r->log_io);
    r->log = fresh;
    r->host_owns_log = 0;
    fprintf(stderr, "nisaba: the databases here have applied entry %llu and their log is"
                    " gone; starting a new one from there\n", (unsigned long long)at);
    fflush(stderr);
    return BJ_OK;
}

/* Crashed attempts and superseded generations, swept at open the way
 * the store's contract promises. Best-effort throughout. */
static void startup_sweep(replica *r) {
    /* And an install that was being copied: it has been restored by now, or
     * it never got as far as mattering. */
    dbuf all = {0};
    if (root_list_files(r->rt, NULL, 0, &all) == BJ_OK) {
        for (size_t at = 0; at < all.len; at += strlen((const char *)all.data + at) + 1) {
            const char *name = (const char *)all.data + at;
            if (strncmp(name, STAGE_PREFIX, sizeof STAGE_PREFIX - 1) == 0)
                r->ns->remove(r->ns->ctx, name, (uint32_t)strlen(name));
        }
    }
    dbuf_free(&all);
    dbuf plan = {0};
    if (sst_sweep_plan(r->store, &plan) == BJ_OK)
        remove_all(r->ns, plan.data, plan.len);
    dbuf_free(&plan);
    if (!sst_has_latest(r->store)) return;
    /* A store log is in use only when a generation was adopted; every
     * other store log -- and the legacy file, if the chosen log is the
     * store's -- is history. The prune keeps whichever log is open. */
    dbuf listing = {0}, keep = {0}, prune = {0};
    if (root_list_files(r->rt, NULL, 0, &listing) == BJ_OK &&
        sst_log_name(r->store, sst_latest_gen(r->store), &keep) == BJ_OK &&
        sst_prune_logs_plan(r->store, listing.data, (uint32_t)listing.len,
                            (const char *)keep.data, (uint32_t)keep.len,
                            &prune) == BJ_OK) {
        remove_all(r->ns, prune.data, prune.len);
    }
    dbuf_free(&listing); dbuf_free(&keep); dbuf_free(&prune);
}

/* ---- the clock ---------------------------------------------------------- */

/*
 * A tick every heartbeat is enough. Asking the node for its exact next deadline
 * would be a second copy of the timer arithmetic; a slice is the
 * transport's own business and cannot be wrong, only coarse.
 *
 * DERIVED FROM THE HEARTBEAT, not fixed: coarse is only harmless while
 * the slice is well under the interval it is meant to deliver. A 20ms
 * slice cannot deliver a 10ms heartbeat at all -- it would round every
 * beat up and quietly halve the leader's contact rate -- and against a
 * 500ms heartbeat it is 25 wakeups spent finding nothing to do. Half the
 * heartbeat is the most that can never round a beat away; 20ms is the
 * floor, because below that the wakeups cost more than the precision is
 * worth.
 */
#define REPLICA_TICK_MS 20

static int tick_for(int64_t heartbeat_ms) {
    int64_t half = heartbeat_ms / 2;
    if (half < REPLICA_TICK_MS) return REPLICA_TICK_MS;
    return half > INT32_MAX ? INT32_MAX : (int)half;
}

int replica_set_read_offload(replica *r, int threads, int64_t min_docs) {
    if (!r) return BJ_ERR_STATE;
    if (min_docs >= 0) r->read_min_docs = min_docs;
    if (threads < 0) return BJ_OK;

    /* Replacing a pool would orphan whatever it is running, and nothing
     * needs to: this is called once, from argv. */
    if (r->readers) return BJ_ERR_STATE;
    r->read_threads = threads;
    if (threads == 0) return BJ_OK;

    /*
     * No more in flight than there are pendings, because a pending is what
     * an answer comes back to: one deferred answer per connection means the
     * two bounds are the same bound seen from either end.
     */
    r->readers = rdpool_open(threads, REPLICA_MAX_PENDING);
    if (!r->readers) {
        /* Said, not swallowed: a server asked for reader threads and
         * running without them is a different server. */
        r->read_threads = 0;
        return BJ_ERR_STATE;
    }
    return BJ_OK;
}

int replica_set_write_thread(replica *r, int on) {
    if (!r) return BJ_ERR_STATE;
    if (!on) return BJ_OK;
    /* Replacing a running writer would orphan whatever it holds, and
     * nothing needs to: this is called once, from argv. */
    if (r->writer) return BJ_ERR_STATE;
    r->writer = wr_open(r->inst);
    /* Said, not swallowed: a server asked for a writer thread and
     * applying inline is a different server. */
    return r->writer ? BJ_OK : BJ_ERR_STATE;
}

void replica_set_max_batch(replica *r, uint32_t bytes) {
    /* rn_set_limits keeps its default on 0, so this needs no policy of
     * its own -- one place decides what 0 means. */
    if (r && r->node) rn_set_limits(r->node, bytes);
}

void replica_set_index_chunk(replica *r, uint32_t k) {
    /* The same bounds the entry validator enforces
     * (dc_wal_index_chunk_spec): a value an entry would refuse must not
     * be settable. Applies to chunks THIS member proposes -- the
     * resumer's, and through the instance every session's. */
    if (!r || k < 1 || k > 1000000) return;
    r->index_chunk = k;
    if (r->inst) dbi_set_index_chunk(r->inst, k);
}

void replica_timing_resolve(replica_timing *tm) {
    if (!tm) return;
    int given_min = tm->min_election_ms > 0;
    if (!given_min) tm->min_election_ms = RN_DEFAULT_MIN_ELECTION;
    if (tm->max_election_ms <= 0) {
        /* Twice the minimum when a minimum was given and no maximum: the
         * default pair's own ratio, so widening the floor widens the
         * spread with it instead of collapsing it to nothing. */
        tm->max_election_ms = given_min ? tm->min_election_ms * 2
                                        : RN_DEFAULT_MAX_ELECTION;
    }
    if (tm->heartbeat_ms <= 0) tm->heartbeat_ms = RN_DEFAULT_HEARTBEAT;
}

/*
 * ---- WHOSE CLUSTER IS THIS -----------------------------------------------
 *
 * Two questions, asked once, at startup, over the peer wire's read-only
 * identity message (raft_msg.h's RAFT_MSG_IDENTITY). Both have to be
 * answered before this member votes, because a vote is a promise and the
 * whole problem is a member making one it has no business making.
 *
 *   DOES THIS CLUSTER ALREADY EXIST?  A member with a --peer list and an
 *   EMPTY log is claiming to be founding one. That claim is falsifiable:
 *   if any listed peer has history, the cluster is already here and this
 *   directory is not a founder's. Emptying a member's directory is not a
 *   crash Raft tolerates -- a crash keeps the log, the term and the vote;
 *   a wipe takes all three and brings the member back wearing the same id
 *   with no memory of what it promised, so it votes twice in one term and
 *   can vote for a candidate whose log is missing entries its own
 *   acknowledgement helped commit. Measured, before this existed: two
 *   wiped members electing each other and telling the member that held
 *   7,319 committed entries to adopt theirs, and -- with a single wipe --
 *   a leader answering a linearizable read with 768 of the 784 documents
 *   it had just acknowledged. So it refuses to start and says what to do
 *   instead, which is to join a NEW id rather than resurrect an old one.
 *
 *   AND IS IT THE ONE I BELONG TO?  Group ids that both exist and differ
 *   mean a directory has been carried to the wrong deployment, or a
 *   --peer list points at somebody else's cluster. Also a refusal: the
 *   alternative is one cluster's entries replicated over another's files.
 *
 * WHY NOT A JOIN, AND WHY NOT A VOTE. Both need a leader, and a
 * leaderless moment is not an answer to "are you there" -- it is the
 * moment this check matters most. The identity message is answered by any
 * member in any role out of its own files, so an election in progress
 * changes nothing about it.
 *
 * ONLY THE BOOTSTRAP PATH. A --join is a different claim ("let me in"),
 * and it is the legitimate way for a genuinely new member to arrive with
 * an empty log; refusing that would make joining impossible. A joiner
 * that reuses a dead member's id is a separate footgun, and the message
 * below names the remedy for it.
 *
 * UNREACHABLE IS NOT AN ANSWER, and that is this check's honest limit. A
 * peer that does not reply, or that is too old to know the message,
 * proves nothing -- so a cold boot, where nobody is up yet, proceeds
 * exactly as it always did. That is the direction the ambiguity has to
 * fall: refusing on silence would mean no cluster could ever be started.
 */
#define GROUP_ASK_MS 1500

/* replica.h defines REPLICA_REFUSED; this is only where it is produced. */

typedef struct {
    int      any_history;    /* a peer has entries: the cluster is here   */
    int      claims_us;      /* ...and our id is in its member set        */
    uint64_t theirs;         /* the first non-zero group id seen          */
    uint64_t from;           /* the peer that reported `theirs`           */
    uint64_t history_from;   /* the peer that reported history            */
    uint64_t term;           /* the highest term any peer reported        */
} group_survey;

/*
 * HAS THIS DIRECTORY EVER BEEN A MEMBER? Asked by name rather than by
 * opening anything: a log file exists or it does not, and which names
 * count as a log is this file's rule (open_best_log) rather than a thing
 * for the caller to re-derive.
 *
 * A blank directory is the state of a member that has just been
 * provisioned AND of one whose disk was lost -- telling those two apart is
 * what the identity question is for. This only answers the local half.
 */
int replica_directory_is_blank(root_state *rt, int *blank) {
    *blank = 1;
    dbuf listing = {0};
    int e = root_list_files(rt, NULL, 0, &listing);
    if (e) { dbuf_free(&listing); return e; }
    for (size_t at = 0; at < listing.len; ) {
        size_t end = at;
        while (end < listing.len && listing.data[end] != '\0') end++;
        const char *name = (const char *)listing.data + at;
        size_t n = end - at;
        if ((n == strlen(REPLICA_WAL) && memcmp(name, REPLICA_WAL, n) == 0) ||
            (n > strlen(REPLICA_SNAP_PREFIX) &&
             memcmp(name, REPLICA_SNAP_PREFIX, strlen(REPLICA_SNAP_PREFIX)) == 0)) {
            *blank = 0;
            break;
        }
        at = end + 1;
    }
    dbuf_free(&listing);
    return BJ_OK;
}

/* One address, one question. Shared by the boot survey below and by the
 * pre-join check in server/main.c, which asks the same thing of a seed
 * before it asks to be let in. */
static int ask_one(const char *host, int port, uint64_t asking,
                   rmsg_identity *out) {
    dbuf q = {0};
    if (rmsg_build_identity(asking, &q)) { dbuf_free(&q); return 0; }
    dbuf reply = {0};
    char err[160];
    err[0] = '\0';
    int rc = peers_call(host, port, q.data, (uint32_t)q.len, GROUP_ASK_MS,
                        &reply, err, sizeof err);
    int got = 0;
    if (rc == 0 && rmsg_identity_read(reply.data, (uint32_t)reply.len, out) == BJ_OK)
        got = 1;
    dbuf_free(&reply);
    dbuf_free(&q);
    return got;
}

int replica_ask_identity(const char *host, int port, uint64_t asking_id,
                         int *has_history, int *is_member, uint64_t *group) {
    rmsg_identity id;
    if (!ask_one(host, port, asking_id, &id)) return 0;
    if (has_history) *has_history = id.last_index > 0 || id.base_index > 0;
    if (is_member) *is_member = id.is_member;
    if (group) *group = id.group;
    return 1;
}

static void ask_identity(replica *r, group_survey *s) {
    for (uint32_t i = 0; i < peers_count(r->px); i++) {
        rmsg_identity id;
        if (ask_one(peers_host_at(r->px, i), peers_port_at(r->px, i),
                    r->self_id, &id)) {
            /* The highest term anybody admits to. A blank member spends it
             * before it starts, so the term it woke into cannot be voted in
             * twice across a restart -- see settle_group. */
            if (id.term > s->term) s->term = id.term;
            if (id.last_index > 0 || id.base_index > 0) {
                if (!s->any_history) s->history_from = peers_id_at(r->px, i);
                s->any_history = 1;
                if (id.is_member) s->claims_us = 1;
            }
            if (id.group && !s->theirs) {
                s->theirs = id.group;
                s->from = peers_id_at(r->px, i);
            }
        }
        /* Enough. One peer with history falsifies a claim to be founding
         * this cluster, and one group id is enough to compare against --
         * so the common case is a single round trip, and the timeout is
         * only paid for peers that are genuinely unreachable. */
        if (s->any_history || s->theirs) break;
    }
}

static int settle_group(replica *r, int joined, uint64_t given) {
    uint64_t onfile = 0;
    int e = group_load(r->ns, &onfile);
    if (e) return e;

    /*
     * A directory told it belongs to a cluster it does not. Caught before
     * anything is asked of anybody: the operator has changed the answer
     * to a question this directory already answered, and one of the two is
     * a mistake nobody else can adjudicate.
     */
    if (given && onfile && given != onfile) {
        fprintf(stderr,
            "nisaba: refusing to start: --group says %llu and this directory"
            " was written by cluster %llu.\n"
            "  A directory reused between clusters, or the wrong --group."
            " Neither is safe to guess at.\n",
            (unsigned long long)given, (unsigned long long)onfile);
        fflush(stderr);
        return REPLICA_REFUSED;
    }
    const uint64_t mine = given ? given : onfile;

    const int blank = elog_last_index(r->log) == 0 && elog_base_index(r->log) == 0;
    const int have_peers = r->px && peers_count(r->px) > 0;

    /*
     * ASKED WHENEVER THERE IS ANYBODY TO ASK, including when this
     * directory already knows which cluster it belongs to -- that is the
     * case the mismatch check exists for, and an earlier version skipped
     * it precisely then, so a directory pointed at another cluster sailed
     * through. The cost is one round trip, since the survey stops at the
     * first decisive answer.
     */
    group_survey s = {0};
    if (have_peers) ask_identity(r, &s);

    /*
     * AN EMPTY DIRECTORY BESIDE PEERS THAT HAVE A LOG: START, BUT DO NOT
     * VOTE.
     *
     * This used to refuse to start, and that was wrong in a way only a
     * mixed C/Node test noticed: the shape has TWO causes and refusing
     * punished the ordinary one.
     *
     *   A BOOTSTRAP MEMBER THAT STARTS LATE. Three members are placed
     *   together, two come up, elect a leader and take writes, and the
     *   third's first ever boot happens seconds later. Its peers have
     *   history and their member set contains its id -- indistinguishable
     *   from the case below. Concurrent placement makes that a race, not a
     *   mistake, so refusing meant a placed member could lose its boot to
     *   timing and never come back. Measured in pure C: two members of a
     *   trio, 20 documents, then member 3's first boot refused for ever.
     *
     *   A MEMBER WHOSE DIRECTORY WAS EMPTIED. Not a crash Raft tolerates: a
     *   crash keeps the log, the term and the vote, and a wipe takes all
     *   three, so the member comes back wearing the same id with no memory
     *   of what it promised. Measured both ways -- two wiped members
     *   electing each other and telling the member that held 7,319
     *   committed entries to adopt theirs, and a single wipe electing a log
     *   16 documents short of what a leader had acknowledged.
     *
     * What both failures needed was this member's VOTE, and a vote is the
     * one thing it has no business casting: it holds nothing to compare
     * logs with. So it holds no franchise until its log is non-empty
     * (rn_hold_vote_while_blank), which is the moment it has heard from the
     * leader of its term and holds that leader's entries. It replicates,
     * it is installed into, it serves stale reads, it acknowledges -- an
     * acknowledgement says "I stored this", which is true, unlike a vote.
     *
     * AND THE TERM IT WOKE INTO IS SPENT, DURABLY, before the node starts.
     * The in-memory hold ends when entries arrive; the danger that outlives
     * it is a RESTART with those entries and a stale pre-wipe vote in the
     * same term. Writing (term, self) as the hard state closes that with
     * the ordinary rule -- one vote per term, already used -- and costs a
     * legitimate new member nothing: it votes from the next term on, and
     * every election bumps the term.
     *
     * The residual, stated rather than hidden: a vote granted pre-wipe in a
     * term NO surviving peer ever observed is not covered, because nothing
     * here can know of it. That needs a second member's evidence to vanish
     * as well, which is outside the single-fault model this addresses.
     */
    if (blank && !joined && s.any_history) {
        fprintf(stderr,
            "nisaba: this directory is empty and member %llu already has a log,"
            " so this node will replicate but NOT VOTE until it has entries of"
            " its own.\n"
            "  %s\n"
            "  Either is ordinary; they cannot be told apart from here, and a"
            " member that does not vote cannot vote twice in one term nor elect"
            " a log missing committed entries. The franchise returns by itself"
            " once the leader has sent something.\n",
            (unsigned long long)s.history_from,
            s.claims_us
                ? "This node's id is already in that member's set: either a"
                  " bootstrap member starting late, or one whose directory was"
                  " emptied."
                : "This node's id is NOT in that member's set, so it is not"
                  " replicating anything yet -- check --peer and --join.");
        fflush(stderr);
        /* Spend the term first: if this write fails, the hold alone would be
         * a promise that a restart could break. */
        if (s.term > elog_current_term(r->log)) {
            e = elog_set_hard_state(r->log, s.term, r->self_id);
            if (e) return e;
        }
        rn_hold_vote_while_blank(r->node, 1);
    }

    if (mine && s.theirs && mine != s.theirs) {
        fprintf(stderr,
            "nisaba: refusing to start: this directory belongs to cluster %llu"
            " and member %llu belongs to cluster %llu.\n"
            "  A --peer list pointing at somebody else's cluster, or a directory"
            " carried to the wrong deployment. Nothing is replicated over"
            " either of them.\n",
            (unsigned long long)mine, (unsigned long long)s.from,
            (unsigned long long)s.theirs);
        fflush(stderr);
        return REPLICA_REFUSED;
    }

    /* Written down on the first boot that was given one, so that a later
     * boot with the wrong --group is caught rather than believed. */
    if (given && !onfile) {
        e = group_store(r->ns, given);
        if (e) return e;
    }
    rn_set_group(r->node, mine);
    return BJ_OK;
}

/* The set this process's own flags describe: itself, and every --peer. */
static int bootstrap_set(uint64_t self_id, const peers *px, dbuf *out) {
    bj_builder *b = bj_builder_new();
    if (!b) return BJ_ERR_OOM;
    int e = bj_begin_array(b);
    if (!e) e = put_member(b, self_id, peers_self_host(px), peers_self_port(px));
    for (uint32_t i = 0; !e && px && i < peers_count(px); i++)
        e = put_member(b, peers_id_at(px, i), peers_host_at(px, i), peers_port_at(px, i));
    if (!e) e = bj_end_array(b);
    if (!e) e = bj_builder_error(b);
    size_t len = 0;
    const uint8_t *d = e ? NULL : bj_builder_data(b, &len);
    if (!e) e = d ? dbuf_put(out, d, len) : BJ_ERR_STATE;
    bj_builder_free(b);
    return e;
}

/*
 * A RESTORED BACKUP IS A NEW CLUSTER (docs/s3-backup.md), whatever cluster it
 * was taken in. Its snapshot names that one's members, and a server going by
 * them waits for the votes of machines that are gone, or finds that it is not
 * one of them.
 *
 * What a restore leaves is a snapshot and nothing else. A member always has a
 * log, from its first boot, and an install or a compaction keeps the old one
 * until the new is durable. So: no log, no database, and none of the records
 * a member keeps beside them.
 *
 * Written before the log is, because the log is what ends the evidence.
 */
static int found_from_backup(replica *r, const uint8_t *members, uint32_t len) {
    dbuf latest = {0}, listing = {0}, logs = {0};
    uint64_t at = 0, term = 0;
    int e = latest_boundary(r, &latest, &at, &term);
    dbuf_free(&latest);
    if (e || !at || files_applied(r)) return e;

    e = root_list_files(r->rt, NULL, 0, &listing);
    if (!e) e = sst_log_candidates(r->store, listing.data, (uint32_t)listing.len, &logs);
    int only = !e && !logs.len;
    const size_t plen = strlen(REPLICA_SNAP_PREFIX), flen = strlen(FOUNDED_FILE);
    for (size_t i = 0; only && i < listing.len; ) {
        const char *name = (const char *)listing.data + i;
        size_t n = 0;
        while (i + n < listing.len && name[n]) n++;
        if (n > 2 && !memcmp(name, "__", 2) &&
            !(n > plen && !memcmp(name, REPLICA_SNAP_PREFIX, plen)) &&
            !(n == flen && !memcmp(name, FOUNDED_FILE, flen))) only = 0;
        i += n + 1;
    }
    dbuf_free(&logs);
    dbuf_free(&listing);
    if (e || !only) return e;
    e = founded_store(r->ns, at, members, len);
    if (e) return e;
    fprintf(stderr, "nisaba: this directory holds a backup and nothing else; starting a new"
                    " cluster from it at entry %llu\n", (unsigned long long)at);
    fflush(stderr);
    return BJ_OK;
}

int replica_open(bj_ns *ns, dbi *inst, uint64_t self_id, peers *px,
                 const uint8_t *members, uint32_t members_len,
                 uint64_t now, root_state *rt, uint64_t snapshot_entries,
                 uint64_t group, const replica_timing *tm, replica **out) {
    if (!ns || !inst || !out || !self_id) return BJ_ERR_STATE;
    if (px && peers_count(px) > rn_max_peers()) return RAFT_ERR_CAPACITY;
    *out = NULL;
    replica *r = (replica *)calloc(1, sizeof *r);
    if (!r) return BJ_ERR_OOM;
    r->ns = ns;
    r->inst = inst;
    r->px = px;
    r->rt = rt;
    r->snap_every = snapshot_entries;
    r->self_id = self_id;
    /* No reader threads unless asked for, and a floor that puts the
     * smallest moved read at roughly a quarter of a millisecond of
     * scanning -- measured at ~0.22us per document, so a thousand of them
     * is about the point where a queue hop stops being the bigger cost. */
    r->read_threads = 0;
    r->read_min_docs = REPLICA_READ_MIN_DOCS;
    r->index_chunk = DBS_INDEX_CHUNK_DEFAULT;
    /* Non-zero, or xorshift stays at zero forever and every member draws
     * the same nothing -- which is the bug this exists to avoid. */
    r->rnd = (self_id * 0x9E3779B97F4A7C15ULL) ^ (now + 0x100000001B3ULL);
    if (!r->rnd) r->rnd = 0x9E3779B97F4A7C15ULL;

    r->store = sst_new(REPLICA_SNAP_PREFIX, (uint32_t)strlen(REPLICA_SNAP_PREFIX));
    if (!r->store) { free(r); return BJ_ERR_OOM; }

    /* The store first, then the log, then the reconciliation between
     * them -- the order IS the naming rule replica.h states. All of it
     * before the node exists, and before any database opens: a restore
     * replaces the very files a database handle would be positioned in. */
    dbuf bootstrap = {0};
    int e = bootstrap_set(self_id, px, &bootstrap);
    if (!e) e = store_scan_adopt(r);
    if (!e) e = found_from_backup(r, members && members_len ? members : bootstrap.data,
                                  members && members_len ? members_len
                                                         : (uint32_t)bootstrap.len);
    if (!e) e = open_best_log(r);
    if (!e) e = restore_if_unusable(r);
    if (e) {
        if (r->log) elog_free(r->log);
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
        dbuf_free(&r->log_name);
        dbuf_free(&bootstrap);
        sst_free(r->store);
        free(r);
        return e;
    }

    r->node = rn_new(self_id, r->log);
    if (!r->node) {
        dbuf_free(&bootstrap);
        elog_free(r->log);
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
        dbuf_free(&r->log_name);
        sst_free(r->store);
        free(r);
        return BJ_ERR_OOM;
    }
    rn_set_ns(r->node, ns);
    rn_set_snapstore(r->node, r->store);

    /*
     * The clock, before the timers are armed. Each field falls back on
     * its own, so a caller that only widens the election timeout keeps
     * the default heartbeat -- and the tick follows the heartbeat
     * whichever way it came.
     */
    {
        replica_timing clock = tm ? *tm : (replica_timing){0};
        replica_timing_resolve(&clock);
        rn_set_timing(r->node, clock.min_election_ms, clock.max_election_ms,
                      clock.heartbeat_ms);
        r->tick_ms = tick_for(clock.heartbeat_ms);
    }

    /*
     * The group to BOOTSTRAP with: the set a join came back with, on this
     * boot or an earlier one, and otherwise the process's own argv. Without either
     * that is one member -- it elects itself, commits by counting only
     * itself, and every message it would send has nobody to send it to.
     *
     * A --peer list has to be the same on every member, because a member
     * missing from one node's list is a vote that node will never count.
     * That is the cost of bootstrapping by argv, and the reason it stops
     * mattering the moment the log has a CONFIG entry of its own.
     */
    dbuf joined = {0};
    if (members && members_len) {
        e = joined_store(ns, members, members_len);
    } else if (!px || !peers_count(px)) {
        e = joined_load(ns, &joined);
        if (e == BJ_ERR_STATE) {
            /* Not a guess worth making: what is left is a member that would
             * take itself for the whole cluster. */
            fprintf(stderr, "nisaba: refusing to start: this node joined a cluster, and the"
                            " record of which (%s) cannot be read. Join it again.\n", JOINED_FILE);
            fflush(stderr);
            e = REPLICA_REFUSED;
        }
    }
    if (e) {
        /* reported below */
    } else if (members && members_len) {
        e = rn_set_members(r->node, members, members_len);
    } else if (joined.len) {
        e = rn_set_members(r->node, joined.data, (uint32_t)joined.len);
    } else {
        e = rn_set_members(r->node, bootstrap.data, (uint32_t)bootstrap.len);
    }
    dbuf_free(&joined);
    dbuf_free(&bootstrap);
    if (e) { replica_close(r); return e; }

    /*
     * ...and then the log, which outranks it. Before the timers are
     * armed, because what this finds decides whether this node is a
     * voter at all -- and a member that campaigned on a bootstrap set of
     * one before reading its own log would elect itself into a cluster
     * that already has a leader.
     */
    e = adopt_from_log(r);
    if (!e) e = sync_peers(r);      /* the bootstrap set's addresses, if the log had none */
    if (e) { replica_close(r); return e; }

    /* Whose cluster this is, and whether it already exists somewhere
     * else. Before anything is served, and before a vote can be cast. */
    e = settle_group(r, members != NULL, group);
    if (!e) e = reconcile_lost_log(r);
    if (e) { replica_close(r); return e; }
    startup_sweep(r);       /* which keeps the log just settled on */
    {
        dbuf latest = {0};
        uint64_t boundary = 0, bterm = 0;
        e = latest_boundary(r, &latest, &boundary, &bterm);
        dbuf_free(&latest);
        if (e) { replica_close(r); return e; }
        if (elog_base_index(r->log) > boundary) r->snap_owed = 1;
    }

    /*
     * Where the database already is. Both numbers are the host's to
     * know: C starts at zero and would replay a prefix that is already
     * applied.
     *
     * The FLOOR is the database's, not the log's -- the log's commit
     * marker is advisory and rides the next sync, so it can sit behind
     * what was applied, and resuming from it would perform committed
     * commands a second time. An insert would come back a duplicate,
     * which is survivable; an $inc would silently count twice, which is
     * not. Anything committed above the floor is replayed by the pump on
     * the first tick, which is what makes a crash between commit and
     * apply a non-event.
     */
    r->applied = dbi_applied_floor(inst);
    /*
     * And the instance's own mark, which survives what no per-database
     * record can: a dropDatabase takes the directory, catalog and all,
     * and after the log compacts past it the survivors' max understates
     * what this instance applied. The mark holds the last committed
     * generation's boundary -- proven state, never speculation -- and
     * taking the max here is what makes an already-restored instance
     * boot as itself instead of restoring again (applied.h).
     */
    {
        uint64_t mark = 0;
        if (applied_mark_load(r->ns, &mark) == BJ_OK) r->mark = mark;
        /*
         * USED ONLY WHEN IT COVERS THE WHOLE LOG. A mark below the log's
         * last index would make replay resume above the per-database
         * records but below entries whose prerequisites a drop may have
         * destroyed -- the exact -37 the restore exists to prevent, now
         * with the restore suppressed. When mark == last there is nothing
         * left to replay, so there is nothing left to halt on: the one
         * case the mark may decide, and exactly the idle-instance case
         * whose every-boot restore it exists to end. Anything partial
         * falls back to the per-database floor and the restore net,
         * unchanged.
         */
        if (r->mark >= elog_last_index(r->log) && r->mark > r->applied)
            r->applied = r->mark;
    }
    /*
     * The floor is a MAX over databases, and a replicated dropDatabase can
     * remove the database that held it -- after which the surviving ones
     * report something older. Above the base that regression is legal and
     * replay is the answer: re-applying recreates the dropped database entry
     * by entry, and the drop entry removes it again.
     *
     * BELOW the base it is not a replay plan, and this line used to make it
     * one anyway -- on the reasoning that the snapshot the base came from is
     * the state at the base. It is; the live files were not, having moved
     * past the base and lost the record of doing so, and a member that
     * resumed here halted on the first entry naming what a drop had removed.
     * restore_if_unusable now restores that snapshot before this runs, so by
     * the time the clamp is reached the files really are the state at the
     * base and it has nothing left to paper over. Kept as the backstop for
     * the one case that cannot be restored -- no generation at the base at
     * all -- where resuming is still better than refusing to start.
     */
    /*
     * AND IF IT IS ABOUT TO PAPER OVER ONE, SAY SO DOWNWARD.
     *
     * The clamp above is the backstop for the case nothing can restore:
     * the files account for less than the log's base, so the entries in
     * between are simply gone and resuming beats refusing to start. A
     * member in that state must not be RESCUED by the engine's other
     * accommodation -- making a collection an entry names and this
     * database does not have (dbs_set_replay_gap says why that is
     * normally safe and why it is not here). Without this it would
     * build an index over an empty tree the leader built over a full
     * one, and serve it; with it, the first such entry refuses and the
     * member halts, which is what "a state it cannot account for" is
     * supposed to cost.
     *
     * The condition is the one restore_if_unusable already names
     * `unaccountable`, re-read here because a restore may have just
     * fixed it.
     *
     * IT IS SET ONCE AND NEVER CLEARED, and that is not an oversight in
     * either direction. It must not clear on catching up: the missing
     * entries are gone for good, so a member that reaches the log's head
     * this way is still one whose files cannot account for what came
     * before -- it is caught up, not whole. It must clear on an INSTALL,
     * which is the actual cure, and it does: the install path closes the
     * instance and opens a new one (server/main.c's site, around
     * `replica_adopt`), and a fresh dbi starts ungapped. If that ever
     * becomes an in-place swap, this flag has to be cleared there by
     * hand, or a member the leader just repaired will go on halting on
     * the first entry naming a collection it has not got.
     */
    dbi_set_replay_gap(r->inst, dbi_applied_floor(r->inst) < elog_base_index(r->log));

    if (r->applied < elog_base_index(r->log))
        r->applied = elog_base_index(r->log);
    r->submitted = r->applied;
    rn_seed_commit(r->node, r->applied > elog_commit_index(r->log)
                                ? r->applied : elog_commit_index(r->log));
    rn_applied(r->node, r->applied);

    /*
     * Running, on THIS clock. Starting the node at zero and then ticking
     * it with a monotonic reading would make its first tick look like a
     * jump of however long the machine has been up -- which on a native
     * host elects it instantly, by accident, and hides the fact that the
     * election timer was never really running. (It did. wasip2, whose
     * guest clock starts near zero, is where it showed.)
     */
    rn_start(r->node, (int64_t)now, rnd01(r));

    /*
     * A group of one stands for election NOW rather than counting down
     * to it. There is nobody to disturb -- leader stickiness and the
     * pre-vote round exist to protect a live leader from a challenger,
     * and there is neither -- and the alternative is a server that
     * refuses writes for a random fraction of a second after it starts,
     * which is a startup race every client would have to know about.
     *
     * Only for one voter. A restarting MEMBER of a real cluster must
     * count down like everyone else: campaigning on startup is how a
     * rolling restart becomes an election storm.
     */
    if (rn_quorum(r->node) == 1) {
        e = rn_campaign(r->node, rnd01(r));
        if (!e) e = rn_tick(r->node, (int64_t)now, rnd01(r));
        /* Sent, not cleared: one voter can still have learners, and a
         * request dropped here is one the node waits on for ever. */
        if (!e) e = flush_out(r);
        rn_effects_clear(r->node);
        if (e) { replica_close(r); return e; }
    }

    /* From here every database this instance opens can replay the log,
     * which is what makes a watch on any of them resumable. */
    {
        dbs_log reader = { r, log_base, log_floor, log_entry };
        e = dbi_set_log(inst, &reader);
        if (e) { replica_close(r); return e; }
    }

    *out = r;
    return BJ_OK;
}

void replica_close(replica *r) {
    if (!r) return;
    /*
     * THE READER THREADS FIRST, before anything else here is touched.
     * Every one of them may be inside a read view, and a view points into
     * files the instance owns -- rdpool_close joins them and frees the
     * views of jobs that never ran. Nothing below this line is safe while
     * another thread is still reading.
     */
    if (r->readers) { rdpool_close(r->readers); r->readers = NULL; }
    /* The writer next, for the same reason: it applies into the
     * instance, and everything below this line assumes nothing else is
     * inside the engine. (Idle here by construction -- the handoff is
     * synchronous -- but the join is the proof, not the assumption.) */
    if (r->writer) { wr_close(r->writer); r->writer = NULL; }
    /* And a copy under way: the next boot begins its own. */
    snap_drop(r, 0);
    stage_drop(r);
    origins_forget(r);
    /* The instance outlives this call in some teardowns, and a reader
     * whose ctx has been freed must not be reachable from it. */
    if (r->inst) dbi_set_log(r->inst, NULL);
    for (int i = 0; i < REPLICA_MAX_PENDING; i++)
        if (r->waiting[i].used) pending_release(&r->waiting[i]);
    /* The node first: a log it rebased for itself (an install, a local
     * compaction) is its own and rn_free closes it. The one WE opened is
     * ours -- elog_free does not close the handle behind the io; the one
     * that opened it closes it, which is this. */
    if (r->node) rn_free(r->node);
    if (r->host_owns_log) {
        if (r->log) elog_free(r->log);
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
    }
    dbuf_free(&r->builds);
    dbuf_free(&r->log_name);
    sst_free(r->store);
    free(r);
}

int      replica_is_leader(const replica *r) { return r && rn_role(r->node) == RAFT_LEADER; }
uint64_t replica_leader_id(const replica *r) { return r ? rn_leader_id(r->node) : 0; }

int replica_adopt_pending(const replica *r) {
    return r && r->node && rn_adopt_pending(r->node);
}

/* ---- an install, put in place behind the state it replaces --------------
 *
 * Copying a snapshot onto the live files takes as long as the databases are
 * big, and this used to do it with the loop stopped: a member that heard
 * nobody, answered nobody and missed its heartbeats. Now it is in halves.
 *
 * replica_adopt_begin moves the LOG (rn_adopt_log), which is a few
 * kilobytes, and starts copying the generation to files of its own beside
 * the live ones. The member goes on: it takes entries, acknowledges them,
 * votes, and answers stale reads from the state it had. It applies nothing
 * and does not stand for election.
 *
 * replica_adopt_finish, once the copies are durable, has only names to
 * change, and that is all the databases are closed for.
 *
 * RESTORING_FILE is there from before the log moves until after the last
 * name has, so a crash anywhere between restores the generation at the next
 * start (restore_if_unusable) and replays the log above it.
 */
static uint32_t stage_name(char *out, size_t cap, uint32_t i) {
    return (uint32_t)snprintf(out, cap, STAGE_PREFIX "%u.bj", i);
}

static void stage_drop(replica *r) {
    if (!r->stage) return;
    sc_abandon(r->stage);
    sc_free(r->stage);
    r->stage = NULL;
}

/* Begin copying the latest generation's files to names of their own. */
static int stage_begin(replica *r) {
    dbuf latest = {0}, name = {0};
    uint32_t n = 0;
    heldfile *held = held_files(r, &latest, &n);
    snapcopy *copy = sc_new(r->ns, NULL);
    int e = copy ? BJ_OK : BJ_ERR_OOM;
    if (!e && !held) e = SST_ERR_MANIFEST;
    for (uint32_t i = 0; !e && i < n; i++) {
        char to[40];
        const uint32_t to_len = stage_name(to, sizeof to, i);
        bj_io io;
        name.len = 0;
        e = sst_data_name(r->store, sst_latest_gen(r->store), (const char *)held[i].role,
                          held[i].role_len, &name);
        if (!e) e = r->ns->open(r->ns->ctx, (const char *)name.data, (uint32_t)name.len, 0, &io);
        if (!e) e = sc_add(copy, &io, held[i].size, to, to_len, NULL);
    }
    if (!e) e = sc_start(copy);
    free(held);
    dbuf_free(&latest);
    dbuf_free(&name);
    if (e) { sc_abandon(copy); sc_free(copy); return e; }
    r->stage = copy;
    return BJ_OK;
}

/* Superseded: the legacy log, older store logs, and older generations. */
static void sweep_superseded(replica *r) {
    r->ns->remove(r->ns->ctx, REPLICA_WAL, (uint32_t)strlen(REPLICA_WAL));
    dbuf listing = {0}, keep = {0}, prune = {0}, sweep = {0};
    if (root_list_files(r->rt, NULL, 0, &listing) == BJ_OK &&
        sst_log_name(r->store, sst_latest_gen(r->store), &keep) == BJ_OK &&
        sst_prune_logs_plan(r->store, listing.data, (uint32_t)listing.len,
                            (const char *)keep.data, (uint32_t)keep.len,
                            &prune) == BJ_OK) {
        remove_all(r->ns, prune.data, prune.len);
    }
    if (sst_sweep_plan(r->store, &sweep) == BJ_OK)
        remove_all(r->ns, sweep.data, sweep.len);
    dbuf_free(&listing); dbuf_free(&keep); dbuf_free(&prune); dbuf_free(&sweep);
}

int replica_adopt_begin(replica *r) {
    if (!r) return BJ_ERR_STATE;
    /* A newer install, while an older one was still being copied. */
    stage_drop(r);
    int e = restoring_begin(r->ns);
    if (e) return e;
    const uint64_t boundary = rn_adopt_boundary(r->node);
    elog *old = NULL;
    e = rn_adopt_log(r->node, &old);
    if (e) return e;
    if (old) {
        /* The log we lent came back; the node owns its rebased one. */
        elog_free(old);
        if (r->log_io.close) r->log_io.close(r->log_io.ctx);
        memset(&r->log_io, 0, sizeof r->log_io);
    }
    r->host_owns_log = 0;
    r->log = rn_log(r->node);
    r->restoring = boundary;
    rn_hold_campaign(r->node, 1);
    sweep_superseded(r);

    /* Without the copies the files are written in place at the end, with the
     * loop stopped: slower for everybody, and just as right. */
    e = stage_begin(r);
    if (e) {
        fprintf(stderr, "replica: an install cannot be copied in the background (%s)\n",
                dc_strerror(e));
        fflush(stderr);
    }
    return BJ_OK;
}

int replica_adopt_ready(const replica *r) {
    int rc;
    return r && r->restoring && !rn_adopt_pending(r->node) &&
           (!r->stage || sc_done(r->stage, &rc));
}

/* The databases with a file among `names`, and the root, made durable. */
static int sync_names(replica *r, const char *names, size_t len) {
    const char *last = NULL;
    size_t last_len = 0;
    int e = BJ_OK;
    for (size_t at = 0; !e && at < len; at += strlen(names + at) + 1) {
        const char *slash = strchr(names + at, '/');
        if (!slash) continue;
        const size_t n = (size_t)(slash - (names + at));
        if (last && n == last_len && memcmp(last, names + at, n) == 0) continue;
        last = names + at;
        last_len = n;
        e = root_sync_db(r->rt, last, (uint32_t)n);
    }
    if (!e && r->ns->sync) e = r->ns->sync(r->ns->ctx);
    return e;
}

int replica_adopt_finish(replica *r, const char *victims, size_t victims_len) {
    if (!replica_adopt_ready(r)) return BJ_ERR_STATE;
    const uint64_t boundary = r->restoring;
    int copied = BJ_ERR_STATE;
    if (r->stage) (void)sc_done(r->stage, &copied);
    if (copied) {
        if (r->stage) {
            fprintf(stderr, "replica: copying an install in the background failed (%s);"
                            " copying it now\n", dc_strerror(copied));
            fflush(stderr);
        }
        stage_drop(r);          /* first: it may be what filled the disk */
    }

    dbuf latest = {0}, live = {0};
    uint32_t n = 0;
    heldfile *held = held_files(r, &latest, &n);
    int e = held ? BJ_OK : SST_ERR_MANIFEST;
    if (!e && !copied && sc_count(r->stage) != n) e = BJ_ERR_STATE;

    /* What the generation does not have goes first. A journal left behind is
     * the sharp one: recovery would replay it over a restored file. */
    for (size_t at = 0; !e && at < victims_len; at += strlen(victims + at) + 1) {
        const uint32_t len = (uint32_t)strlen(victims + at);
        heldfile key = { .live = (const uint8_t *)victims + at, .live_len = len };
        if (!bsearch(&key, held, n, sizeof *held, held_by_live))
            e = r->ns->remove(r->ns->ctx, victims + at, len);
    }
    for (uint32_t i = 0; !e && !copied && i < n; i++) {
        char from[40];
        const uint32_t from_len = stage_name(from, sizeof from, i);
        e = instns_rename(r->ns, from, from_len, (const char *)held[i].live, held[i].live_len);
    }
    if (!e && copied) e = restore_live_files(r, &latest);
    for (uint32_t i = 0; !e && i < n; i++) {
        e = dbuf_put(&live, held[i].live, held[i].live_len);
        if (!e) e = dbuf_put(&live, (const uint8_t *)"", 1);
    }
    if (!e) e = sync_names(r, (const char *)live.data, live.len);
    if (!e) e = sync_names(r, victims, victims_len);
    free(held);
    dbuf_free(&latest);
    dbuf_free(&live);
    if (e) return e;
    if (r->stage) { sc_free(r->stage); r->stage = NULL; }   /* the files have moved */

    origins_forget(r);
    r->applied = boundary;
    r->submitted = boundary;
    /* The adopted generation is this member's whole state and the rebased
     * log starts at its boundary, so a committed generation proves the mark
     * (applied.h). Best-effort: a miss costs one restore, converging. */
    (void)applied_mark_store(r->ns, boundary);
    r->mark = boundary;
    r->mark_carries = 0;
    e = restoring_end(r->ns);
    if (e) return e;
    r->restoring = 0;
    rn_hold_campaign(r->node, 0);

    /*
     * Whatever is STILL waiting is waiting on an instance that no longer
     * exists, and cannot be answered out of one that never held its state.
     *
     * This used to say it was empty in every ordinary run, because a
     * follower refuses reads and writes -- and that was right until a
     * follower began offloading its STALE reads to worker threads, which is
     * the one kind of read it does serve. Such a read is drained before
     * adoption and its finished answer parked here, so releasing the lot
     * threw away a correct answer and left its client owed one forever.
     *
     * The caller now delivers everything the drain landed BEFORE calling
     * this (server/main.c's install site), so what reaches here is only what
     * genuinely has no answer: a write parked on a log this node no longer
     * has. That is not "ordinarily empty" as an accident of routing any
     * more -- it is empty because the answers were handed over first.
     */
    for (int i = 0; i < REPLICA_MAX_PENDING; i++)
        if (r->waiting[i].used) pending_release(&r->waiting[i]);

    fprintf(stderr, "nisaba: snapshot install adopted at index %llu\n",
            (unsigned long long)boundary);
    fflush(stderr);
    return BJ_OK;
}

void replica_set_instance(replica *r, dbi *inst) {
    if (!r) return;
    r->inst = inst;
    if (inst) {
        dbs_log reader = { r, log_base, log_floor, log_entry };
        dbi_set_log(inst, &reader);
        /* The writer's copy of the same pointer. Refused only if
         * something is still unapplied, which the install path's drain
         * has already made impossible -- so a refusal here is a broken
         * invariant worth hearing about, not a state to limp on in. */
        if (r->writer && wr_set_instance(r->writer, inst) != BJ_OK) {
            fprintf(stderr, "replica: the writer would not adopt the new"
                            " instance; applies stay inline\n");
            fflush(stderr);
            wr_close(r->writer);
            r->writer = NULL;
        }
    }
}

uint32_t replica_peer_count(const replica *r) {
    if (!r) return 0;
    uint32_t mlen = 0;
    const uint8_t *ms = members_of(r, &mlen);
    if (!ms) return 0;
    cur c = { ms, mlen, 0 };
    uint32_t n = 0;
    if (array_begin(&c, &n) != BJ_OK) return 0;
    uint32_t others = 0;
    for (uint32_t i = 0; i < n; i++) {
        size_t start = c.pos;
        if (skip_value(&c) != BJ_OK) return others;
        if (record_id(c.d + start, (uint32_t)(c.pos - start)) != r->self_id) others++;
    }
    return others;
}

int replica_wait_ms(const replica *r, uint64_t now) {
    (void)now;
    if (!r) return REPLICA_TICK_MS;
    /* A copy this thread is making itself is work that is ready now. */
    if (r->snap && !sc_threaded(r->snap->copy)) return 0;
    /*
     * WORK THAT IS READY NOW IS NOT WORK TO SLEEP ON.
     *
     * Committed entries this member has not applied yet are the answer
     * to somebody's write, sitting one apply away. The transport learns
     * about them by ticking -- so if the loop sleeps first, that write
     * waits a whole tick interval for nothing.
     *
     * On a cluster it never showed: the acks that MOVED the commit index
     * are themselves peer traffic, so poll() is already awake and the
     * next pass applies immediately. A GROUP OF ONE has no peers and no
     * traffic. It commits inside rn_propose -- there is nobody to hear
     * from -- and then the loop, with nothing to wake it, sleeps the
     * full tick before noticing. Every write on a single-member cluster
     * cost one tick: 27ms at the default heartbeat, measured, and it
     * tracked the tick exactly when the heartbeat was changed (a 400ms
     * heartbeat made writes 202ms). That is ~37 writes/s where the same
     * member unlogged does thousands.
     *
     * `dbi_stream_pending` right above this in server/main.c's wait
     * computation is the same rule for change events, for the same
     * reason: something is deliverable because state changed rather than
     * because a socket did.
     *
     * It cannot spin: apply_committed either advances `applied` or
     * halts the replica outright.
     */
    if (r->restoring) return r->stage && !sc_threaded(r->stage) ? 0 : r->tick_ms;
    if (r->applied < rn_commit_index(r->node)) {
        if (!r->writer) return 0;
        /*
         * With a writer, "committed and unapplied" is ready work for
         * THIS thread only when it can act now: finished applies to
         * reap, or -- with the writer idle -- entries to hand over or a
         * barrier entry to apply here. While the writer is chewing, the
         * wake pipe in the pollset ends the sleep the moment an apply
         * lands, and the reap that follows tops the queue back up; a
         * zero here would just be a spin against a busy thread.
         */
        int unapplied = wr_unapplied(r->writer);
        if (wr_inflight(r->writer) > unapplied) return 0;   /* reapable now */
        if (unapplied == 0 &&
            r->submitted < rn_commit_index(r->node) &&
            r->submitted + 1 <= elog_last_index(r->log)) return 0;
        return r->tick_ms;
    }
    return r->tick_ms;
}

/* ---- the apply pump ----------------------------------------------------- */

/*
 * Everything committed and not yet applied, in log order.
 *
 * A deterministic failure is a RESULT -- every replica applying the same
 * prefix reaches the same verdict -- so it is reported to whoever
 * proposed it and the pump carries on. Anything else is this replica
 * having diverged from the ones that did not hit it, and the honest
 * thing is to stop.
 *
 * rn_applied is called for EVERY entry, including the ones with nothing
 * to apply (a leader's NOOP, a CONFIG): the node settles what that
 * unlocks, and an index skipped here is a client waiting forever.
 */
/*
 * HOW MANY ENTRIES ONE PASS MAY APPLY.
 *
 * The pump used to run until it caught up, and applying is the loop
 * thread's own work: a burst of committed entries is a burst of documents
 * written with nothing else served in between. That is the head-of-line
 * blocking the reader-thread milestone left behind, and it is not only a
 * writer's problem -- a follower catching up after a partition applies
 * everything it was sent in one pass too.
 *
 * A budget makes it resumable, which costs nothing to arrange because it
 * already is: `applied` advances per entry, the pump runs again on every
 * message and every tick, and the only thing that must not happen is
 * stopping with work left and nothing to wake it -- which cannot happen
 * here, since a tick always comes.
 *
 * 32 is chosen against the measurement rather than by taste: at 20,000
 * documents an unbounded pass held 8 sockets of point reads at 2% of their
 * idle rate, and the pass is what they were waiting behind.
 */
#define REPLICA_APPLY_BUDGET 32u

/*
 * How many entries may sit with the writer at once -- handed over and
 * not yet reaped. One wave's worth: the round machinery paces proposals
 * in REPLICA_WAVE steps, so a queue that swallows a whole wave lets the
 * writer chew one while the loop serves reads and proposes the next.
 * Memory-bounded like every other table here: an entry past the cap
 * simply waits in the log, which is where entries wait.
 */
#define REPLICA_WRITER_DEPTH 64u

/*
 * WHY the log could not produce a committed entry -- the diagnosis the
 * halt owes whoever has to act on it, shared by the inline pump and the
 * reap path (which learns of the failure after the payload it would have
 * printed from is gone, and re-fetches it from the log).
 */
static void halt_say(replica *r, uint64_t index, int rc) {
    const uint8_t *cmd = NULL;
    size_t cmd_len = 0;
    int op = -1;
    const uint8_t *coll = NULL;
    uint32_t coll_len = 0;
    uint64_t term = 0;
    int type = 0;
    const uint8_t *p = NULL;
    size_t plen = 0;
    if (elog_get(r->log, index, &term, &type, &p, &plen) == BJ_OK && p &&
        dbi_entry_cmd(p, (uint32_t)plen, NULL, 0, &cmd, &cmd_len) == BJ_OK && cmd) {
        if (dc_wal_parse(cmd, (uint32_t)cmd_len, &op, &coll, &coll_len)) op = -1;
    }
    fprintf(stderr, "replica: entry %llu (opcode %d, collection"
                    " '%.*s') would not apply: %s\n",
            (unsigned long long)index, op,
            (int)(coll ? coll_len : 0), coll ? (const char *)coll : "",
            dc_strerror(rc));
    fflush(stderr);
}

/*
 * Apply ONE entry on THIS thread: the inline pump's whole body, and the
 * writer path's barrier entries -- a CONFIG (it mutates the node, which
 * is loop-owned), a destructive command (it unmakes files that read
 * views and the writer itself may be inside), and anything that is not
 * an ordinary document write. The caller has copied the payload out of
 * the log, and -- on the writer path -- has drained the writer first.
 */
static int apply_one_here(replica *r, uint64_t index, int type, dbuf *payload) {
    int e = BJ_OK;
    /*
     * A membership change taking effect. The index guard skips one
     * OLDER than the set in force -- the startup scan adopts the
     * last CONFIG in the log, which may sit above the applied floor,
     * and replaying an earlier one would regress the cluster's shape.
     */
    if (type == EL_CONFIG && index >= r->config_index) {
        e = adopt_config(r, payload->data, (uint32_t)payload->len, index);
        if (e) return e;
        /* Whoever just ARRIVED has to be caught up, and the entry
         * that put them here is already behind us: this runs against
         * the peer table sync_peers has now widened, where
         * adopt_config's own pass ran against the set as it stood.
         * A peer in both is asked twice and replicates once
         * (rn_replicate skips one with a request already in
         * flight). */
        if (replica_is_leader(r))
            for (uint32_t i = 0; i < peers_count(r->px); i++)
                rn_replicate(r->node, peers_id_at(r->px, i));
    }

    if (type == EL_NORMAL) {
        /*
         * READERS OUT OF THE WAY FIRST, if this entry unmakes a file.
         *
         * A read view shares its live handles' ios, so it is valid
         * exactly as long as its files are only appended to. Dropping a
         * collection or a database, or any other DDL, leaves a worker's
         * pread aiming at a descriptor that has been closed and very
         * possibly reused -- which returns another file's bytes with no
         * error at all. This drain is not an optimisation to be tuned;
         * it is the correctness argument for the whole design.
         *
         * Only for the destructive ones. An ordinary document write
         * proceeds with reads in flight, which is what keeps a write's
         * latency what it was -- quiescing the whole pump would make
         * every write wait out the longest scan.
         */
        if (r->readers && dbi_entry_wrecks_files(payload->data, (uint32_t)payload->len)) {
            e = replica_wait_reads_idle(r, REPLICA_DRAIN_UNMAKE);
            if (e) return e;
        }

        /* Into whoever proposed it, if that was a client of this
         * process -- because the response is built from exactly what
         * applying produced, and this is the only place it happens.
         * A follower's pump writes into a scratch buffer instead;
         * nobody local is waiting on it. */
        dbuf  scratch = {0};
        dbuf *into = &scratch;
        pending *p = pending_for_index(r, index, &into);
        int rc = dbi_apply(r->inst, index, payload->data, (uint32_t)payload->len, into);
        if (p) p->view[p->at].rc = rc;
        /*
         * Does the instance-level mark carry the floor from here on?
         * A dropDatabase's apply destroys every applied-index record
         * its database held, so after one the mark is the only durable
         * memory; any OTHER apply leaves a per-database record of its
         * own and relieves it (server/applied.h, and the catch-up
         * store in mark_store_if_final).
         */
        if (!rc || dc_is_deterministic(rc))
            r->mark_carries = dbi_entry_is_db_drop(payload->data,
                                                   (uint32_t)payload->len);
        /* Applied on THIS thread, so the writer's event hint cannot know
         * about whatever this fed a stream. */
        if (!r->events_hint && dbi_stream_pending(r->inst)) r->events_hint = 1;
        dbuf_free(&scratch);
        if (rc && !dc_is_deterministic(rc)) {
            /*
             * WHICH ENTRY, and what it was. A halt is the strongest
             * thing this member does -- it stops serving entirely,
             * because the alternative is diverging quietly -- and
             * "halted (-37)" tells whoever has to diagnose it nothing
             * about where to look.
             */
            halt_say(r, index, rc);
            return rc;
        }
    }
    r->applied = index;
    if (r->submitted < index) r->submitted = index;
    rn_applied(r->node, index);
    return BJ_OK;
}

/*
 * CAUGHT UP WITH A DROP AS THE LAST WORD: store the mark. Only now --
 * a mark below the log's last index is ignored by every reader, so
 * storing one mid-stream would be a synced write that says nothing.
 * Idle instances are the whole audience: their next boot reads
 * mark == last, skips both the replay and the restore, and the
 * rewrite-everything-on-every-boot cost is gone. One fsync per
 * drop-terminated burst, nothing on any other write path.
 */
static void mark_store_if_final(replica *r) {
    if (r->mark_carries && r->applied >= rn_commit_index(r->node) &&
        r->applied > r->mark && r->applied >= elog_last_index(r->log)) {
        if (applied_mark_store(r->ns, r->applied) == BJ_OK)
            r->mark = r->applied;
    }
}

/*
 * Everything the writer has FINISHED, brought home: the result routed to
 * whoever proposed the entry, the halt judged (the worker has already
 * parked itself if one is coming -- writer.c says why the judgement
 * cannot wait for this reap), and rn_applied told, in log order, which
 * is completion order because there is one worker.
 */
static int pump_reap(replica *r) {
    if (!r->writer) return BJ_OK;
    wr_drain_wake(r->writer);
    dbuf res = {0};
    int e = BJ_OK;
    for (;;) {
        uint64_t index = 0;
        int rc = 0, have = 0;
        res.len = 0;
        e = wr_reap(r->writer, &index, &rc, &res, &have);
        if (e || !have) break;
        if (index != r->applied + 1) { e = BJ_ERR_STATE; break; }
        dbuf *into = NULL;
        pending *p = pending_for_index(r, index, &into);
        if (p) {
            e = res.len ? dbuf_put(into, res.data, res.len) : BJ_OK;
            if (e) break;
            p->view[p->at].rc = rc;
        }
        if (rc && !dc_is_deterministic(rc)) {
            halt_say(r, index, rc);
            e = rc;
            break;
        }
        /* Only ordinary document writes ride the writer -- a drop is a
         * barrier entry and never reaches here -- and every one of them
         * leaves a per-database record of its own: the mark stops
         * carrying (server/applied.h). */
        r->mark_carries = 0;
        r->applied = index;
        rn_applied(r->node, index);
    }
    dbuf_free(&res);
    return e;
}

/*
 * Hand the writer everything committed that it has room for, in log
 * order, pausing the walk at a BARRIER ENTRY -- anything this thread
 * must apply itself -- until every entry before it has been applied AND
 * reaped, so rn_applied stays in order and the engine is quiet when the
 * barrier work touches it.
 */
static int pump_submit(replica *r) {
    dbuf payload = {0};
    int e = BJ_OK;
    while (!e && r->submitted < rn_commit_index(r->node)) {
        uint64_t index = r->submitted + 1;
        /* COMMITTED IS NOT THE SAME AS PRESENT: an install can leave a
         * commit index above a rebased log's last entry, with the rest
         * on its way from the leader (the inline pump's -9 story). */
        if (index > elog_last_index(r->log)) break;
        if (wr_inflight(r->writer) >= (int)REPLICA_WRITER_DEPTH) break;
        uint64_t term = 0;
        int type = 0;
        const uint8_t *p = NULL;
        size_t plen = 0;
        e = elog_get(r->log, index, &term, &type, &p, &plen);
        if (e) {
            fprintf(stderr, "replica: committed entry %llu is not in the log"
                            " (base %llu, last %llu, commit %llu): %s\n",
                    (unsigned long long)index,
                    (unsigned long long)elog_base_index(r->log),
                    (unsigned long long)elog_last_index(r->log),
                    (unsigned long long)rn_commit_index(r->node),
                    dc_strerror(e));
            fflush(stderr);
            break;
        }
        /* The log owns that pointer and it dies on the next operation on
         * this log -- and the writer outlives many of them. */
        payload.len = 0;
        e = dbuf_put(&payload, p, plen);
        if (e) break;

        int plain = type == EL_NORMAL &&
                    !dbi_entry_wrecks_files(payload.data, (uint32_t)payload.len);
        if (!plain) {
            /* A barrier entry. Everything before it must be applied and
             * REAPED first -- reaped, because rn_applied is called at
             * reap and must stay in log order. The completions that get
             * us there wake the loop through the pipe, and this walk
             * resumes exactly here. */
            if (r->applied < r->submitted) break;
            e = apply_one_here(r, index, type, &payload);
            continue;
        }
        e = wr_submit(r->writer, index, payload.data, (uint32_t)payload.len);
        if (e) break;
        r->submitted = index;
    }
    dbuf_free(&payload);
    return e;
}

static int apply_committed(replica *r) {
    /* The entries above an install are entries on ITS state, and the files
     * are still the old one. */
    if (r->restoring) return BJ_OK;
    /*
     * THE ASYNCHRONOUS PUMP, when there is a writer: bring home what has
     * finished, hand over what has committed, and DO NOT WAIT -- the
     * loop goes back to its sockets while the writer chews, and a
     * completion wakes it through the pipe in the pollset. The paths
     * that need today's caught-up state before they read it call
     * apply_caught_up below instead.
     */
    if (r->writer) {
        int e = pump_reap(r);
        if (!e) e = pump_submit(r);
        if (!e) mark_store_if_final(r);
        return e;
    }
    dbuf payload = {0};
    int e = BJ_OK;
    uint32_t applied_here = 0;
    while (r->applied < rn_commit_index(r->node)) {
        if (++applied_here > REPLICA_APPLY_BUDGET) break;
        uint64_t index = r->applied + 1;
        /*
         * COMMITTED IS NOT THE SAME AS PRESENT.
         *
         * The commit index is knowledge about the CLUSTER -- an entry a
         * quorum has stored -- and the log is what has physically arrived
         * here. They are the same thing on a member whose log only ever
         * grows, and an install makes them differ: adoption replaces this
         * member's log with one based at the generation's boundary, which
         * can sit BELOW a commit index it had already learned. The entries
         * in between are committed and on their way from the leader; they
         * are not divergence, and asking the log for one gets -9.
         *
         * Without this line that -9 became a HALT, because the pump treats
         * anything non-deterministic as "this member has diverged" -- the
         * strongest thing it does. Measured in a soak that kills leaders:
         *
         *   snapshot install adopted at index 23174
         *   committed entry 23178 is not in the log
         *       (base 23174, last 23177, commit 23232)
         *   halted (-9: Argument out of range)
         *
         * -- a member that had applied 23231 and compacted its own log
         * there, then adopted an install at 23174, applied the three
         * entries that had arrived since, and stopped serving for good over
         * the fourth. Stopping the sweep is all that is needed: the pump
         * runs again on every message and tick, so the rest applies as it
         * lands. The fprintf in pump_submit still fires for the case that
         * IS a fault -- an index below the log's base, which is state this
         * member needs and nothing can supply.
         */
        if (index > elog_last_index(r->log)) break;
        uint64_t term = 0;
        int type = 0;
        const uint8_t *p = NULL;
        size_t plen = 0;
        e = elog_get(r->log, index, &term, &type, &p, &plen);
        if (e) {
            fprintf(stderr, "replica: committed entry %llu is not in the log"
                            " (base %llu, last %llu, commit %llu): %s\n",
                    (unsigned long long)index,
                    (unsigned long long)elog_base_index(r->log),
                    (unsigned long long)elog_last_index(r->log),
                    (unsigned long long)rn_commit_index(r->node),
                    dc_strerror(e));
            fflush(stderr);
            break;
        }
        /* The log owns that pointer and it dies on the next operation on
         * this log -- and dbs_apply can be one. */
        payload.len = 0;
        e = dbuf_put(&payload, p, plen);
        if (e) break;
        e = apply_one_here(r, index, type, &payload);
        if (e) break;
    }
    dbuf_free(&payload);
    if (!e) mark_store_if_final(r);
    return e;
}

/*
 * Today's caught-up semantics, for the paths that READ state right after
 * pumping (a read's floor, a snapshot's boundary): everything handed to
 * the writer is waited out -- results delivered, never discarded -- and
 * the walk continues until the commit index or until nothing can advance
 * (an install's gap, a halt). Returns with the writer IDLE, which is
 * what lets the caller touch live trees with no further ceremony. One
 * budgeted pass without a writer, exactly what these callers always got.
 */
static int apply_caught_up(replica *r) {
    int e = apply_committed(r);
    if (e || !r->writer) return e;
    for (;;) {
        if (wr_unapplied(r->writer) > 0) {
            wr_wait_applied(r->writer);
            e = pump_reap(r);
            if (e) return e;
        }
        if (r->applied >= rn_commit_index(r->node)) return BJ_OK;
        uint64_t before = r->applied;
        e = apply_committed(r);
        if (e) return e;
        if (r->applied == before && wr_unapplied(r->writer) == 0) return BJ_OK;
    }
}

/*
 * The boundary pause, replica-shaped: everything loop-side that touches
 * a live tree or a session -- a plan, a cursor step, a stream drain, a
 * client's teardown -- runs between these two calls. Bounded by ONE
 * entry's apply, which the staged index build capped; free when the
 * writer is idle or absent, which is most of the time and every
 * unreplicated server.
 */
static void engine_pause(replica *r)  { if (r->writer) wr_pause(r->writer); }
static void engine_resume(replica *r) {
    if (!r->writer) return;
    /* Whatever ran inside this pause may have fed a stream -- a watch
     * resume replaying the log, a session step -- and only this thread
     * knows. Checked once per window, while the writer is still parked,
     * so the transport's drain gate can never sleep on events that
     * exist (writer.h's wr_events has the other half). */
    if (!r->events_hint && dbi_stream_pending(r->inst)) r->events_hint = 1;
    wr_resume(r->writer);
}

/* An abandoned plan releases session state, which is an engine touch
 * like any other -- and it happens on enough error paths that the pair
 * earns a wrapper. */
static void abandon_paused(replica *r, uint64_t token) {
    engine_pause(r);
    dbi_abandon(r->inst, token);
    engine_resume(r);
}

/* ---- proposing ---------------------------------------------------------- */

/*
 * ONE WAVE of the round in `p->round`: append as many commands as the node
 * can take right now, from where the last wave stopped.
 *
 * WHY WAVES. rn_propose refuses the entry that hits the await cap -- not
 * the ones before it, which are already in the log and commit anyway -- so
 * a round bigger than the cap used to be refused WHOLE, up front, after
 * asking the capacity question once. That kept all-or-nothing (discovering
 * it mid-way once left 256 of a client's 300 documents landing behind a
 * dropped connection) at the price of making the operation impossible:
 * `updateMany` plans one command per matched document, so over 20,000
 * documents it answered -70 and did nothing, on every replicated
 * deployment. Waves keep the property that matters -- a wave is appended
 * whole or not at all -- and let the round be any size.
 *
 * A WAVE IS SMALLER THAN THE BUDGET, deliberately. Filling the await table
 * with one request's commands would starve every other writer for as long
 * as the round lasts, so a wave takes at most REPLICA_WAVE and leaves the
 * rest for whoever else is writing. It also bounds what one settlement
 * costs the loop thread, which is the other half of why a long write hurts.
 *
 * WHAT IT COSTS, stated rather than hidden: a round is no longer atomic in
 * the log. If this member loses leadership between waves, the waves that
 * committed stay committed and the client is told it may have happened
 * (DC_ERR_WRITE_UNKNOWN) -- the same shape
 * updateMany has had all along (every matched document is its own entry, so
 * a crash mid-commit was always partial). What is new is that the window is
 * wider than one append.
 */
#define REPLICA_WAVE 64u

static int propose_wave(replica *r, pending *p) {
    cur c = { p->round.data, p->round.len, 0 };
    uint32_t count = 0;
    int e = array_begin(&c, &count);
    if (e) return e;
    /* Skip what earlier waves already appended: the array is walked from
     * the front because binjson is a forward format, and a round is at most
     * one request's worth of commands. */
    for (uint32_t i = 0; i < p->n; i++) if ((e = skip_value(&c))) return e;

    uint32_t free_now = rn_max_await() - rn_awaiting(r->node);
    uint32_t want = p->total - p->n;
    if (want > REPLICA_WAVE) want = REPLICA_WAVE;
    if (want > free_now) want = free_now;
    /*
     * Nothing fits and nothing of this request is in flight to free
     * anything: there is no settlement coming that would wake it, so this
     * is the one case that still refuses. It takes the whole await table
     * held by other requests, and the caller can act on it.
     */
    if (!want) return DC_ERR_BATCH_TOO_LARGE;

    /*
     * ONE SYNC FOR THE WAVE. rn_propose is one fsync per entry, which for a
     * round of thousands was thousands of them on this thread -- the actual
     * cost behind a long write, not the applying. The wave is bounded, so
     * the pointer arrays are too.
     */
    const uint8_t *pv[REPLICA_WAVE];
    uint32_t lv[REPLICA_WAVE];
    for (uint32_t i = 0; i < want; i++) {
        size_t start = c.pos;
        if ((e = skip_value(&c))) return e;
        pv[i] = c.d + start;
        lv[i] = (uint32_t)(c.pos - start);
    }
    uint32_t got = 0;
    e = rn_propose_batch(r->node, EL_NORMAL, pv, lv, want,
                         p->indices + p->n, &got);
    p->wave_from = p->n;
    p->n += got;
    if (got) p->last = p->indices[p->n - 1];
    if (e) return e;
    /* Nothing appended and no error is not a state this can be left in: the
     * request would wait on an index that does not exist. */
    return got ? BJ_OK : BJ_ERR_STATE;
}

/* Take on a round: keep its commands, size the per-command arrays for all
 * of them, and send the first wave. A plan with no commands would leave
 * nothing to settle on, and the request would wait for an index that will
 * never arrive. */
static int propose_batch(replica *r, pending *p, const dbuf *cmds) {
    cur c = { cmds->data, cmds->len, 0 };
    uint32_t count = 0;
    int e = array_begin(&c, &count);
    if (e) return e;
    if (!count) return BJ_ERR_STATE;

    if (count > p->cap) {
        uint64_t *ix = (uint64_t *)realloc(p->indices, count * sizeof *ix);
        if (!ix) return BJ_ERR_OOM;
        p->indices = ix;
        dbuf *rs = (dbuf *)realloc(p->results, count * sizeof *rs);
        if (!rs) return BJ_ERR_OOM;
        memset(rs + p->cap, 0, (count - p->cap) * sizeof *rs);
        p->results = rs;
        dbs_result *v = (dbs_result *)realloc(p->view, count * sizeof *v);
        if (!v) return BJ_ERR_OOM;
        p->view = v;
        p->cap = count;
    }
    p->round.len = 0;
    if ((e = dbuf_put(&p->round, cmds->data, cmds->len))) return e;
    p->total = count;
    p->n = 0;
    return propose_wave(r, p);
}

/* ---- the outbox ---------------------------------------------------------
 *
 * Everything the node wants said, said. Requests go to the peer they are
 * addressed to; a reply goes back on the CONVERSATION its request
 * arrived on, looked up by the correlation id this file minted for it.
 *
 * Looked up rather than remembered from the call, because a reply is not
 * necessarily the answer to the message being handled right now: a join
 * parked seconds ago is settled by the CONFIG entry applying, in a call
 * that is handling nothing at all.
 *
 * A peer that cannot be reached is failed HERE rather than left: the
 * node will not replace a request it still believes is in flight, so a
 * correlation id that produces no answer and no failure is that peer's
 * cursor wedged for good. The failures are collected first and delivered
 * after, because rn_on_fail mutates the node and the outbox this is
 * walking is only valid until it does.
 */
static int flush_out(replica *r) {
    uint32_t n = rn_out_count(r->node);
    if (!r->px) { rn_out_clear(r->node); return BJ_OK; }

    dbuf unreachable = {0};
    int e = BJ_OK;
    for (uint32_t i = 0; i < n && !e; i++) {
        uint32_t len = 0;
        const uint8_t *msg = rn_out_bytes(r->node, i, &len);
        uint64_t corr = rn_out_corr(r->node, i);
        if (!msg) continue;
        if (rn_out_is_reply(r->node, i)) {
            conversation *c = conv_find(r, corr);
            if (c) {
                e = peers_answer(r->px, c->from, c->theirs, msg, len);
                conv_close(c);
            } else if (!r->said_no_conversation) {
                /* Unreachable by construction -- every id the node can
                 * reply on was minted by conv_open, and a conversation is
                 * closed only by the reply that ends it -- and said out
                 * loud anyway, because the only thing worse than a peer
                 * waiting for an answer that was built is nobody knowing
                 * it was. */
                r->said_no_conversation = 1;
                fprintf(stderr, "replica: a reply with no conversation to send it on\n");
                fflush(stderr);
            }
            continue;
        }
        int rc = peers_request(r->px, rn_out_peer(r->node, i), corr, msg, len);
        if (rc < 0) { e = rc; break; }
        if (rc > 0) e = dbuf_put(&unreachable, (const uint8_t *)&corr, sizeof corr);
    }
    rn_out_clear(r->node);
    for (size_t i = 0; i + sizeof(uint64_t) <= unreachable.len; i += sizeof(uint64_t)) {
        uint64_t corr;
        memcpy(&corr, unreachable.data + i, sizeof corr);
        rn_on_fail(r->node, corr);
    }
    dbuf_free(&unreachable);
    return e;
}

/* Everything the peers have said. */
static int serve_peers(replica *r) {
    if (!r->px) return BJ_OK;
    for (;;) {
        peer_event ev;
        int have = 0;
        int e = peers_next(r->px, &ev, &have);
        if (e) return e;
        if (!have) return BJ_OK;

        if (ev.kind == PEER_EV_REQUEST) {
            conversation *c = conv_open(r, ev.corr, ev.from);
            if (!c) {
                /* Every slot is a question this node still owes an
                 * answer for. Refused explicitly, like every other
                 * bounded table here -- and retryable, which is what a
                 * seed loop makes of it (server/join.h). */
                peers_reject(r->px, ev.from, ev.corr, "too many peer requests at once");
                continue;
            }
            e = rn_handle(r->node, c->mine, ev.bytes, ev.len, rnd01(r));
            if (e) {
                /* A kind this node cannot answer -- an install with no
                 * store to put it in. Refused out loud rather than
                 * dropped, so the sender learns now instead of at its own
                 * timeout, with that peer idle until then. */
                peers_reject(r->px, ev.from, ev.corr, dc_strerror(e));
                conv_close(c);
            }
            e = flush_out(r);
            if (e) return e;
            continue;
        }

        if (ev.kind == PEER_EV_REPLY) rn_on_reply(r->node, ev.corr, ev.bytes, ev.len, rnd01(r));
        else                          rn_on_fail(r->node, ev.corr);
        /* RAFT_ERR_PEER from either is not an error the host acts on: it
         * means the round that id belonged to is over. */
        e = flush_out(r);
        if (e) return e;
    }
}

/*
 * The leader's member record, as a span into the node's own adopted set.
 * That set is where the addresses live (rn_adopted), so a refusal can
 * name where to go instead of merely naming who -- an id alone would
 * send a client back to whichever member it just asked. NULL while there
 * is no leader, which is an election in progress and a "try again".
 */
static const uint8_t *member_record(const replica *r, uint64_t want, uint32_t *len) {
    if (!want) return NULL;
    uint32_t alen = 0;
    const uint8_t *adopted = rn_adopted(r->node, &alen);
    if (!adopted) return NULL;

    const uint8_t *ms; size_t mslen; int found = 0;
    if (obj_get_field(adopted, alen, (const uint8_t *)"members", 7,
                      &ms, &mslen, &found) != BJ_OK || !found) return NULL;

    cur c = { ms, mslen, 0 };
    uint32_t n = 0;
    if (array_begin(&c, &n) != BJ_OK) return NULL;
    for (uint32_t i = 0; i < n; i++) {
        size_t start = c.pos;
        if (skip_value(&c) != BJ_OK) return NULL;
        const uint8_t *rec = c.d + start;
        uint32_t rlen = (uint32_t)(c.pos - start);
        const uint8_t *idv; size_t idlen; int has = 0;
        if (obj_get_field(rec, rlen, (const uint8_t *)"id", 2, &idv, &idlen, &has) != BJ_OK ||
            !has) continue;
        cur ic = { idv, idlen, 0 };
        uint64_t id = 0;
        if (read_u64(&ic, &id) != BJ_OK || id != want) continue;
        *len = rlen;
        return rec;
    }
    return NULL;
}

/* Build a refusal into `out`, naming `toward` as where to go instead --
 * usually the leader, but a refusal fenced by a transfer names the
 * TARGET, because that is where leadership is headed. */
static int refuse_toward(const replica *r, int code, uint64_t toward, dbuf *out) {
    bj_builder *b = bj_builder_new();
    if (!b) return BJ_ERR_OOM;
    const char *msg = dc_strerror(code);
    uint32_t rlen = 0;
    const uint8_t *rec = member_record(r, toward, &rlen);
    int e = bj_begin_object(b);
    if (!e) e = bj_put_key(b, (const uint8_t *)"ok", 2);
    if (!e) e = bj_put_bool(b, 0);
    if (!e) e = bj_put_key(b, (const uint8_t *)"code", 4);
    if (!e) e = bj_put_int(b, code);
    if (!e) e = bj_put_key(b, (const uint8_t *)"msg", 3);
    if (!e) e = bj_put_string(b, (const uint8_t *)msg, (uint32_t)strlen(msg));
    if (!e) e = bj_put_key(b, (const uint8_t *)"leaderId", 8);
    if (!e) e = bj_put_int(b, (int64_t)toward);
    if (!e && rec) e = bj_put_key(b, (const uint8_t *)"leader", 6);
    if (!e && rec) e = bj_put_raw(b, rec, rlen);
    if (!e) e = bj_end_object(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t len = 0;
        const uint8_t *d = bj_builder_data(b, &len);
        e = d ? dbuf_put(out, d, len) : BJ_ERR_STATE;
    }
    bj_builder_free(b);
    return e;
}

/* The common shape: the refusal points at the leader. */
static int refuse(const replica *r, int code, dbuf *out) {
    return refuse_toward(r, code, replica_leader_id(r), out);
}

/*
 * A read, behind the proof that it may be shown (raft_node.h's read
 * barriers, section 6.4).
 *
 *   0  answered outright -- a group of one, which has nobody to hear
 *      from, so the barrier is satisfied the moment it is taken
 *   1  performed, and held until a quorum confirms
 *  <0  the transport's problem
 *
 * THE ORDER IS TAKE, APPLY, PERFORM, HOLD, and each step is where it is
 * for a reason.
 *
 * The barrier is taken FIRST, so `read_index` is the commit index as of
 * the instant the read arrived and the confirmation covers a window
 * beginning there. Confirming that a quorum still follows us over that
 * window proves no later leader existed before it, so everything
 * committed before the read asked is at or below `read_index`.
 *
 * The pump runs before the read is performed, so what it reads is at or
 * above `read_index`. It is normally a no-op -- the transport's loop
 * applies before it serves a client -- but resting on that ordering
 * rather than stating it here would make this correct by accident.
 *
 * The read is performed BEFORE the confirmation arrives, which is the
 * cheap half of the argument and is safe: the state served is at or
 * above `read_index`, and serving something NEWER than the barrier
 * requires is allowed. Only serving something older is not.
 */
/*
 * Did the client declare this read stale-tolerant? A top-level
 * `stale: true` on a read request. Anything else -- absent, false,
 * unreadable -- is the default, which is the strong one.
 */
static int req_reads_stale(const uint8_t *req, size_t len) {
    const uint8_t *v; size_t vlen; int found = 0;
    if (obj_get_field(req, len, (const uint8_t *)"stale", 5, &v, &vlen, &found)) return 0;
    if (!found) return 0;
    cur c = { v, vlen, 0 };
    int b = 0;
    return read_bool(&c, &b) == BJ_OK && b;
}

/*
 * The floor the client put under this read: `after: <n>`, a log index
 * it has already been told about (the `commit` a write answered with).
 * 0 -- absent, unreadable, or genuinely zero -- is no floor at all.
 */
static uint64_t req_read_after(const uint8_t *req, size_t len) {
    const uint8_t *v; size_t vlen; int found = 0;
    if (obj_get_field(req, len, (const uint8_t *)"after", 5, &v, &vlen, &found)) return 0;
    if (!found) return 0;
    cur c = { v, vlen, 0 };
    uint64_t at = 0;
    return read_u64(&c, &at) == BJ_OK ? at : 0;
}

/*
 * A read the client declared stale-tolerant, served from this member's
 * own applied state, whatever its role.
 *
 * The refusal below ("staleness presented as authority") is about a
 * follower answering as if it were current when nobody asked it to be.
 * This is the other case: the CLIENT signed the waiver, in the request,
 * where it travels with the read -- so what is served is exactly what
 * was asked for. The staleness is bounded by replication lag (the next
 * heartbeat, on a healthy cluster), and nothing here promises tighter:
 * no barrier, no proof, no read-your-writes.
 *
 * What this buys is the two things a leader-only read path cannot have:
 * every member's CPU serves reads instead of one in three, and a read
 * near a far follower streams its documents locally instead of across
 * the WAN. It is also why there is no role check at all -- a leader
 * serving a stale read just skips the barrier, and a member mid-election
 * keeps answering, which makes flagged reads AVAILABLE through the very
 * window where linearizable ones wait.
 *
 * The pump still runs first: "stale" means behind the cluster, never
 * behind this member's own committed log.
 *
 * READ-YOUR-WRITES, when the client asks for it. `after: <n>` is a log
 * index the client has already been told about -- the `commit` some
 * write answered with -- and this member refuses (-76) rather than
 * serve state older than it. That turns "eventually consistent" into
 * "monotonic, from a floor the client chose": a client that writes and
 * then reads never sees its own write vanish, wherever the read lands.
 * The refusal is cheap to act on -- another member may already be past
 * that index, and this one will be within about a heartbeat -- which is
 * why it is its own code rather than -63 or -66.
 */
/*
 * Would this read be better performed somewhere other than here?
 *
 * Asked in ONE place so the two read paths -- linearizable and stale --
 * cannot come to different conclusions about the same request, and so the
 * counters mean one thing. Only asked when reader threads were asked for:
 * sizing a read costs a collection resolve and a dc_explain, which a
 * server running the default of none must not pay.
 *
 * Nothing acts on the answer yet. It is recorded so the decision can be
 * checked -- by a test, and by an operator through `ping` -- while the
 * server is still answering every read on this thread, which is the only
 * moment at which the routing can be judged apart from the threading.
 */
static int read_is_long(replica *r, const uint8_t *req, size_t len) {
    if (!r || r->read_threads <= 0) return 0;

    /*
     * Counted only if the router had a CHOICE about it, so that
     * longReads + shortReads is the number of decisions rather than the
     * number of read requests. `getMore`, `watch`, `listCollections` and a
     * batched `find` can go nowhere at all -- a cursor and a stream belong
     * to the session -- and recording those as "short" would report a read
     * that was never in question as one judged cheap. Two different facts,
     * and an operator watching these numbers to decide whether reader
     * threads are earning their keep needs them apart.
     *
     * dbs_read_is_long asks this again for its own reasons (it will not
     * perform what it cannot). The check is cheap and the two have
     * different jobs: this one gates counting, that one gates answering.
     */
    if (!dbs_request_is_bare(req, len)) return 0;

    int lng = dbi_read_is_long(r->inst, req, len, r->read_min_docs);
    if (lng) r->reads_long++; else r->reads_short++;
    return lng;
}

/* Both read paths hand a long read over the same way, and the stale one is
 * defined first. */
static int offload_read(replica *r, pending *p, uint64_t client,
                        const uint8_t *req, size_t len,
                        uint64_t barrier, dbuf *out, size_t mark);

static int submit_read_stale(replica *r, pending *p, uint64_t client,
                             const uint8_t *req, size_t len, dbuf *out) {
    /* `out` is the CONNECTION's buffer and may already hold answers built
     * this batch -- see submit_read. Only what this request appends past
     * the mark may be taken back. */
    size_t mark = out->len;
    /*
     * Pumped, not caught up: a follower that is catching up after a
     * partition can hold thousands of committed-unapplied entries, and a
     * stale read that waited them all out would turn "eventually
     * consistent, available now" into "unavailable while behind" --
     * exactly what the flag exists to avoid. The floor below is tested
     * against what has ACTUALLY applied, so a client that asked for
     * read-your-writes still gets the honest refusal; everything after
     * runs under the boundary pause, because the writer is still going.
     */
    int e = apply_committed(r);
    if (e) return e;
    /* After the pump, so the floor is tested against everything this
     * member has actually got -- not against a number that was already
     * stale when the request arrived. */
    if (r->applied < req_read_after(req, len)) {
        e = refuse(r, DC_ERR_BEHIND, out);
        return e ? e : 0;
    }
    /*
     * Long enough to be worth moving? Then move it.
     *
     * This matters MORE here than on the leader's path, not less: a
     * follower refuses a linearizable read outright, so stale reads are
     * the whole of what one serves -- and a follower is where scan-heavy
     * work is sent precisely to keep it off the leader. A scan left on the
     * serving thread here delays every other stale reader AND the apply
     * pump, which is the thing keeping this member current.
     *
     * No barrier: `stale: true` is the client waiving currency, so there
     * is nothing to prove and the answer waits only on the reader.
     */
    engine_pause(r);
    if (read_is_long(r, req, len)) {
        int off = offload_read(r, p, client, req, len, 0, out, mark);
        if (off >= 0) { engine_resume(r); return off; }
    }

    dbuf cmds = {0};
    uint64_t token = 0;
    e = dbi_propose(r->inst, client, req, len, &token, &cmds, out);
    engine_resume(r);
    dbuf_free(&cmds);
    if (e || token) {
        /* A read plans nothing; see submit_read. */
        if (token) abandon_paused(r, token);
        return e ? e : BJ_ERR_STATE;
    }
    return 0;
}

/*
 * An offloaded read is answerable only when BOTH have happened: the reader
 * thread came back, and the barrier settled. Called from each side, so
 * neither has to know whether it is the second.
 */
static void read_maybe_done(pending *p) {
    if (p->offloaded && p->answered && !p->barrier) p->done = 1;
}

/*
 * Hand this read to a reader thread.
 *
 *   1   handed over; the answer will arrive through replica_reap_reads
 *   <0  not handed over, and nothing was consumed -- the caller performs
 *       it here instead
 *
 * EVERY refusal here falls back rather than failing the request. There is
 * no such thing as a read that cannot be answered because it could not be
 * moved: no view (a geo index has none), no free pending slot, a full
 * queue, OOM -- each means "answer it on this thread", which is what the
 * server did for its whole life before this existed. That is why the
 * failure return is negative and distinct from the deferral's 1.
 *
 * The view is minted HERE, on the serving thread, between applies -- never
 * mid-mutation, because a view copies each tree's current committed root
 * and a multi-index write is several trees that agree only at the ends.
 */
static int offload_read(replica *r, pending *p, uint64_t client,
                        const uint8_t *req, size_t len,
                        uint64_t barrier, dbuf *out, size_t mark) {
    if (!r->readers) return -1;
    dc_collection *view = NULL;
    if (dbi_read_view(r->inst, req, len, &view) || !view) return -1;

    uint64_t seq = ++r->next_read_seq;
    if (rdpool_submit(r->readers, client, seq, view, req, len)) {
        /* Not taken: still ours to free. `p` was never marked used, so
         * there is nothing to give back. */
        dbs_read_view_close(view);
        return -1;
    }

    p->used = 1;
    p->client = client;
    p->barrier = barrier;
    p->offloaded = 1;
    p->read_seq = seq;
    p->done = 0;
    r->reads_moved++;

    /*
     * Nothing left to prove? Then the only thing this read is waiting for
     * is the reader thread. Checked here rather than left to the tick, so
     * a barrier that was already satisfied does not hold an answer for a
     * round it does not need.
     *
     * `barrier` of 0 means there was never one to prove: a STALE read is
     * the client waiving currency, so it has nothing to wait for but the
     * reader.
     */
    if (barrier && rn_read_state(r->node, barrier) > 0) {
        rn_read_release(r->node, barrier);
        p->barrier = 0;
    }

    /* This request contributes no bytes now. Anything before `mark`
     * belongs to earlier pipelined requests and still goes out in order. */
    out->len = mark;
    /* The heartbeats the barrier queued go NOW, for the same reason the
     * inline path flushes them: a read that waited a tick for its own
     * proof to start would add the tick interval to every read. */
    int e = flush_out(r);
    return e ? e : 1;
}

static int submit_read(replica *r, pending *p, uint64_t client,
                       const uint8_t *req, size_t len, dbuf *out) {
    /*
     * `out` is the CONNECTION's output buffer, not this request's: with
     * pipelined requests it can already hold answers built this batch
     * and not yet flushed (server/main.c's conn_serve loop). Everything
     * below may only APPEND to it, and a deferral may only take back
     * what it appended itself -- zeroing it wholesale was how a ping's
     * answer vanished and every later answer paired one request early.
     */
    size_t mark = out->len;
    uint64_t barrier = 0, read_index = 0;
    int e = rn_read_barrier(r->node, &barrier, &read_index);
    if (e) {
        /* Not the leader is BJ_ERR_STATE and is caught before this is
         * called; what is left is a table full of reads this node has
         * not finished proving. Refused explicitly, like every other
         * bounded table here. */
        e = refuse(r, DC_ERR_TOO_MANY_CLIENTS, out);
        return e ? e : 0;
    }

    /*
     * NO PUMP ON THE READ PATH -- and that is a measured decision, not an
     * omission. The floor below is the read's own arrival, so the read
     * needs nothing applied that is not applied already: every
     * acknowledgement this loop ever delivered was reaped before it went
     * out, and the tick pumped before this pass served anybody. The pump
     * call that used to sit here made every point read absorb a slice of
     * reap-and-submit work during a write burst -- most of the gap
     * between read p50 idle and read p50 during a round, for freshness
     * nothing required.
     */

    /* Leadership may have arrived THIS pass, after the tick's own
     * noticing: the floor below must be this term's. */
    note_role(r);

    /*
     * THE FLOOR IS THE READ'S OWN ARRIVAL, NOT THE COMMIT INDEX'S -- and
     * the difference is the whole latency story of the writer thread.
     *
     * `read_index` (the commit index as the read arrived) is what the
     * node's contract names, and it is SUFFICIENT: everything committed
     * is at or below it. But it is more than linearizability NEEDS. A
     * read must reflect every write some client was ACKNOWLEDGED for
     * before the read began -- and an acknowledgement is built from the
     * apply's own result, on this thread, so a write acked before this
     * read arrived was applied here before it arrived: it sits at or
     * below `r->applied` as of this line. The committed-but-unapplied
     * backlog behind a burst is, by the same token, a set of writes
     * NOBODY has been told about yet, and a read that reflects none of
     * them is concurrent with them, which linearizability permits.
     *
     * The one thing `applied` cannot vouch for is a write a PREVIOUS
     * leader acknowledged: covered by the term's floor (`lin_floor` --
     * leader completeness puts every such write at or below the log as
     * this member took over), waited out once per term and gone. The
     * barrier below still supplies the leadership proof, unchanged.
     */
    if (r->applied < r->lin_floor) {
        e = apply_caught_up(r);
        if (e) { rn_read_release(r->node, barrier); return e; }
        if (r->applied < r->lin_floor) {
            /*
             * The floor is not here yet -- a leadership fresh enough
             * that its term-start entry has not committed and applied.
             * PARKED, not refused: the window is one commit round wide,
             * and the tick performs this read the moment `applied`
             * covers the floor. The barrier stays held and settles
             * through the offloaded-read machinery; every barrier
             * terminates, so a floor that never arrives (leadership
             * lost again) still ends in the refusal the barrier's loss
             * writes.
             */
            p->used = 1;
            p->client = client;
            p->barrier = barrier;
            p->offloaded = 1;
            p->done = 0;
            p->wait_floor = r->lin_floor;
            e = dbuf_put(&p->parked, req, len);
            if (e) { pending_release(p); rn_read_release(r->node, barrier); return e; }
            out->len = mark;
            e = flush_out(r);
            return e ? e : 1;
        }
    }

    /*
     * Long enough to be worth moving? Then move it, and if that cannot be
     * arranged for any reason, fall through and perform it here -- which is
     * what this server did for its whole life before reader threads.
     *
     * Under the boundary pause either way: the writer may be mid-entry,
     * and both the sizing and the view -- or the inline read itself --
     * walk live trees. Bounded by one entry's apply.
     */
    engine_pause(r);
    if (read_is_long(r, req, len)) {
        int off = offload_read(r, p, client, req, len, barrier, out, mark);
        if (off >= 0) { engine_resume(r); return off; }
    }

    dbuf cmds = {0};
    uint64_t token = 0;
    e = dbi_propose(r->inst, client, req, len, &token, &cmds, out);
    engine_resume(r);
    dbuf_free(&cmds);
    if (e || token) {
        /* A read plans nothing. A token here means the classifier and
         * the session disagree about what this op does, which is the one
         * thing that must never be true (db_session.h says why). */
        if (token) abandon_paused(r, token);
        rn_read_release(r->node, barrier);
        return e ? e : BJ_ERR_STATE;
    }

    if (rn_read_state(r->node, barrier) > 0) {
        rn_read_release(r->node, barrier);
        return 0;                       /* nothing to prove; already proved */
    }

    p->used = 1;
    p->client = client;
    p->barrier = barrier;
    p->done = 0;
    /* Only THIS request's answer defers -- the bytes past the mark.
     * Anything before it belongs to earlier pipelined requests and goes
     * out on the ordinary flush, in order. */
    e = dbuf_put(&p->answer, out->data + mark, out->len - mark);
    if (e) { pending_release(p); rn_read_release(r->node, barrier); return e; }
    out->len = mark;                    /* it goes out through replica_ready */
    /* The heartbeats the barrier queued go NOW: a read that waited a
     * tick for its own proof to start would add the tick interval to
     * every read in the cluster. */
    e = flush_out(r);
    return e ? e : 1;
}

/*
 * What this member is, and how far it has got.
 *
 * `ping` is the one thing a follower still answers once reads belong to
 * the leader, so it is where a follower says so -- otherwise a member
 * that is not the leader is a black box over the wire, and a cluster
 * nobody can watch replicate is one nobody can operate. It reports and
 * promises nothing: `applied` is this member's own floor at the moment
 * it was asked, which is exactly the number that must not be used to
 * serve a read nobody declared stale-tolerant.
 *
 * A server without --raft never reaches here and answers the plain
 * { ok, pong } it always did.
 */
static int replica_status(const replica *r, dbuf *out) {
    static const char *const ROLE[] = { "follower", "candidate", "leader" };
    int role = rn_role(r->node);
    bj_builder *b = bj_builder_new();
    if (!b) return BJ_ERR_OOM;
    int e = bj_begin_object(b);
    if (!e) e = bj_put_key(b, (const uint8_t *)"ok", 2);
    if (!e) e = bj_put_bool(b, 1);
    if (!e) e = bj_put_key(b, (const uint8_t *)"pong", 4);
    if (!e) e = bj_put_bool(b, 1);
    if (!e) e = bj_put_key(b, (const uint8_t *)"role", 4);
    if (!e) {
        const char *name = (role >= 0 && role <= 2) ? ROLE[role] : "unknown";
        e = bj_put_string(b, (const uint8_t *)name, (uint32_t)strlen(name));
    }
    if (!e) e = bj_put_key(b, (const uint8_t *)"leaderId", 8);
    if (!e) e = bj_put_int(b, (int64_t)replica_leader_id(r));
    if (!e) e = bj_put_key(b, (const uint8_t *)"applied", 7);
    if (!e) e = bj_put_int(b, (int64_t)r->applied);
    if (!e) e = bj_put_key(b, (const uint8_t *)"commit", 6);
    if (!e) e = bj_put_int(b, (int64_t)rn_commit_index(r->node));
    /* The log's bounds -- how an operator (and a test) sees compaction
     * happen: `base` moves when a snapshot commits, and `last - base` is
     * what the next one will cover. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"base", 4);
    if (!e) e = bj_put_int(b, (int64_t)elog_base_index(r->log));
    if (!e) e = bj_put_key(b, (const uint8_t *)"last", 4);
    if (!e) e = bj_put_int(b, (int64_t)elog_last_index(r->log));
    /* Whether this member is holding its own franchise -- it booted with an
     * empty log beside peers that had one, so it replicates but does not
     * vote until it has entries (rn_hold_vote_while_blank). An operator
     * needs to see it, and a test needs to see it CLEAR, which is the half
     * that a log line at startup cannot show. */
    /* An install is being put in place: `applied` is the state it replaces,
     * and so below `base`. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"restoring", 9);
    if (!e) e = bj_put_bool(b, r->restoring != 0);
    if (!e) e = bj_put_key(b, (const uint8_t *)"voteHeld", 8);
    if (!e) e = bj_put_bool(b, rn_vote_held(r->node) ? 1 : 0);
    /* Read routing, for the same reason as the log's bounds above: a
     * decision nobody can observe is a decision nobody can check. Both are
     * 0 on a server that was not asked for reader threads, because it does
     * not ask the question -- and they count DECISIONS, so a read that
     * could never be moved anywhere is in neither. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"readThreads", 11);
    if (!e) e = bj_put_int(b, (int64_t)r->read_threads);
    /* Whether applies run on the writer thread -- the same visibility
     * rule as the read routing: a threading decision nobody can observe
     * is one nobody can check, and the equivalence gate needs to know
     * which server it measured. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"writeThread", 11);
    if (!e) e = bj_put_bool(b, r->writer ? 1 : 0);
    if (!e) e = bj_put_key(b, (const uint8_t *)"longReads", 9);
    if (!e) e = bj_put_int(b, (int64_t)r->reads_long);
    if (!e) e = bj_put_key(b, (const uint8_t *)"shortReads", 10);
    if (!e) e = bj_put_int(b, (int64_t)r->reads_short);
    /* Judged long is not the same as MOVED: a read with no view available
     * (a geo index has none) or one that arrived with the queue full falls
     * back to this thread, and a gap between these two numbers is exactly
     * how an operator sees that happening. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"movedReads", 10);
    if (!e) e = bj_put_int(b, (int64_t)r->reads_moved);
    /* And how often something destructive had to wait for a reader to come
     * out of a view before it could unmake a file. Zero on a server that
     * never overlapped the two, which is most of them. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"drainWaits", 10);
    if (!e) e = bj_put_int(b, (int64_t)r->drain_waits);
    if (!e) e = bj_put_key(b, (const uint8_t *)"drainedReads", 12);
    if (!e) e = bj_put_int(b, (int64_t)r->drained_reads);
    /* The install subset of the two above: a whole instance replaced under
     * a reader, rather than one collection's files. */
    if (!e) e = bj_put_key(b, (const uint8_t *)"installDrains", 13);
    if (!e) e = bj_put_int(b, (int64_t)r->install_drains);
    if (!e) e = bj_put_key(b, (const uint8_t *)"installDrainedReads", 19);
    if (!e) e = bj_put_int(b, (int64_t)r->install_drained_reads);
    if (!e) e = bj_end_object(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t n = 0;
        const uint8_t *d = bj_builder_data(b, &n);
        e = d ? dbuf_put(out, d, n) : BJ_ERR_STATE;
    }
    bj_builder_free(b);
    return e;
}

/* ---- the snapshot ops (docs/s3-backup.md step 3) ------------------------
 *
 * snapshot, latestSnapshot, readSnapshotFile: the client wire's window
 * onto the store this file already keeps. PER-MEMBER, deliberately --
 * they are answered before the leader check, because a follower's
 * generation is a true prefix of history and serving a backup from one
 * offloads the leader. Everything served is the COMMITTED generation:
 * immutable, so no quiesce and no lock; a generation superseded and
 * pruned mid-transfer refuses further reads (DC_ERR_SNAPSHOT_GONE) and
 * the caller restarts from latestSnapshot -- a retry, not a pin,
 * because a pinned generation is disk an operator cannot reclaim, held
 * by a caller that may never come back.
 */

/* One bounded chunk of a generation file per request: big enough to
 * amortize the round trip, small enough that a response frame never
 * balloons (the client bounds responses at 64 MB). */
#define REPLICA_READ_MAX (4u * 1024 * 1024)

static int req_op_is(const uint8_t *req, size_t len, const char *name) {
    const uint8_t *v; size_t vlen; int f = 0;
    if (obj_get_field(req, len, (const uint8_t *)"op", 2, &v, &vlen, &f) || !f) return 0;
    cur c = { v, vlen, 0 };
    const uint8_t *s; uint32_t slen;
    if (take_string(&c, &s, &slen)) return 0;
    return slen == (uint32_t)strlen(name) && memcmp(s, name, slen) == 0;
}

static int req_field_u64(const uint8_t *req, size_t len, const char *key,
                         uint64_t *out_v, int *found) {
    const uint8_t *v; size_t vlen; int f = 0;
    *found = 0;
    if (obj_get_field(req, len, (const uint8_t *)key, (uint32_t)strlen(key),
                      &v, &vlen, &f) || !f) return BJ_OK;
    cur c = { v, vlen, 0 };
    if (read_u64(&c, out_v)) return DC_ERR_REQ_MALFORMED;
    *found = 1;
    return BJ_OK;
}

/* {ok:true, snapshot:<the manifest record, verbatim>} -- gen, boundary,
 * config.live and the file list, spliced raw so the record's shape has
 * exactly one owner (snapstore.h). */
static int snapshot_answer_latest(replica *r, dbuf *out) {
    dbuf rec = {0};
    int has = 0;
    int e = sst_latest(r->store, &rec, &has);
    if (e) { dbuf_free(&rec); return e; }
    if (!has) {
        dbuf_free(&rec);
        return refuse(r, DC_ERR_SNAPSHOT_GONE, out);
    }
    bj_builder *b = bj_builder_new();
    if (!b) { dbuf_free(&rec); return BJ_ERR_OOM; }
    e = bj_begin_object(b);
    if (!e) e = bj_put_key(b, (const uint8_t *)"ok", 2);
    if (!e) e = bj_put_bool(b, 1);
    if (!e) e = bj_put_key(b, (const uint8_t *)"snapshot", 8);
    if (!e) e = bj_put_raw(b, rec.data, (uint32_t)rec.len);
    if (!e) e = bj_end_object(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t n = 0;
        const uint8_t *d = bj_builder_data(b, &n);
        e = d ? dbuf_put(out, d, n) : BJ_ERR_STATE;
    }
    bj_builder_free(b);
    dbuf_free(&rec);
    return e;
}

/* Take one NOW: what the --snapshot-entries trigger does, with the cadence
 * moved to the caller, who is answered when it has committed (1: deferred)
 * while everybody else goes on being served. Refused while an install is
 * moving the state machine (-66, retryable: the moment passes); idempotent
 * when nothing has been applied since the last boundary -- the committed
 * generation already IS the snapshot of this state, so it is the answer. */
static int snapshot_take_now(replica *r, pending *p, uint64_t client, dbuf *out) {
    if (snap_overtaken(r)) return refuse(r, DC_ERR_NOT_CURRENT, out);
    /* All of it, as this member stands: what the writer has yet to finish
     * was committed before the asker asked. */
    const uint64_t floor = r->submitted > r->applied ? r->submitted : r->applied;
    if (floor == 0) return refuse(r, DC_ERR_SNAPSHOT_GONE, out);
    if (floor <= elog_base_index(r->log) && sst_has_latest(r->store))
        return snapshot_answer_latest(r, out);
    p->used = 1;
    p->client = client;
    p->snap_floor = floor;
    return 1;
}

/* The size the latest manifest has for `role`. */
static int snapshot_file_size(replica *r, const uint8_t *role, uint32_t role_len, uint64_t *size) {
    dbuf latest = {0};
    int has = 0, f = 0;
    const uint8_t *files; size_t flen;
    int e = sst_latest(r->store, &latest, &has);
    if (!e && !has) e = DC_ERR_SNAPSHOT_GONE;
    if (!e) e = obj_get_field(latest.data, latest.len, (const uint8_t *)"files", 5,
                              &files, &flen, &f);
    if (!e && !f) e = SST_ERR_MANIFEST;
    uint32_t n = 0;
    cur c = { e ? NULL : files, e ? 0 : flen, 0 };
    if (!e) e = array_begin(&c, &n);
    int found = 0;
    for (uint32_t i = 0; !e && !found && i < n; i++) {
        const uint8_t *o = c.d + c.pos, *s; uint32_t slen;
        const size_t start = c.pos;
        e = skip_value(&c);
        if (!e) e = rec_text(o, c.pos - start, "role", &s, &slen);
        if (e || span_cmp(s, slen, role, role_len) != 0) continue;
        e = rec_u64(o, c.pos - start, "size", size);
        found = 1;
    }
    dbuf_free(&latest);
    return e ? e : found ? BJ_OK : DC_ERR_SNAPSHOT_GONE;
}

/* {gen, role, offset?} -> {ok:true, data, eof, size}: one bounded chunk
 * of one committed generation file, read straight off the store's
 * immutable copy. `gen` must be the committed generation -- naming it
 * is what makes a prune mid-transfer a clean refusal instead of a file
 * that changes identity between chunks. {gen, manifest:true, offset?}
 * reads the MANIFEST file itself, raw -- CRC trailer and all -- because
 * a restore must put back the exact bytes whose validity is the commit
 * (snapstore.h), and a re-encoding is exactly not that. */
static int snapshot_read_file(replica *r, const uint8_t *req, size_t len, dbuf *out) {
    if (!sst_has_latest(r->store))
        return refuse(r, DC_ERR_SNAPSHOT_GONE, out);

    uint64_t gen = 0, offset = 0;
    int found = 0;
    int e = req_field_u64(req, len, "gen", &gen, &found);
    if (e) return refuse(r, e, out);
    if (!found) return refuse(r, DC_ERR_REQ_MISSING_FIELD, out);
    e = req_field_u64(req, len, "offset", &offset, &found);
    if (e) return refuse(r, e, out);

    int manifest = 0;
    {
        const uint8_t *mv; size_t mvlen;
        found = 0;
        if (obj_get_field(req, len, (const uint8_t *)"manifest", 8, &mv, &mvlen, &found))
            return refuse(r, DC_ERR_REQ_MALFORMED, out);
        if (found) {
            cur mc = { mv, mvlen, 0 };
            if (read_bool(&mc, &manifest))
                return refuse(r, DC_ERR_REQ_MALFORMED, out);
        }
    }

    const uint8_t *role = NULL; uint32_t role_len = 0;
    if (!manifest) {
        const uint8_t *rv; size_t rvlen;
        found = 0;
        if (obj_get_field(req, len, (const uint8_t *)"role", 4, &rv, &rvlen, &found))
            return refuse(r, DC_ERR_REQ_MALFORMED, out);
        if (!found) return refuse(r, DC_ERR_REQ_MISSING_FIELD, out);
        cur rc = { rv, rvlen, 0 };
        if (take_string(&rc, &role, &role_len))
            return refuse(r, DC_ERR_REQ_MALFORMED, out);
    }

    if (gen != sst_latest_gen(r->store))
        return refuse(r, DC_ERR_SNAPSHOT_GONE, out);

    dbuf name = {0};
    e = manifest
        ? sst_manifest_name(r->store, gen, &name)
        : sst_data_name(r->store, gen, (const char *)role, role_len, &name);
    if (e) { dbuf_free(&name); return refuse(r, DC_ERR_REQ_MALFORMED, out); }

    bj_io io;
    e = r->ns->open(r->ns->ctx, (const char *)name.data, (uint32_t)name.len, 0, &io);
    dbuf_free(&name);
    /* Absent: a role the manifest never named, or a generation pruned
     * beneath the caller between its chunks. Same remedy either way. */
    if (e) return refuse(r, DC_ERR_SNAPSHOT_GONE, out);

    /* As much as the manifest records: the next snapshot may be adding to
     * this very file (snapcopy.h). */
    uint64_t total = io.size(io.ctx);
    if (!manifest) {
        uint64_t recorded = 0;
        e = snapshot_file_size(r, role, role_len, &recorded);
        if (!e && recorded > total) e = BJ_ERR_EOF;
        if (e) {
            if (io.close) io.close(io.ctx);
            return e == DC_ERR_SNAPSHOT_GONE ? refuse(r, e, out) : e;
        }
        total = recorded;
    }
    if (offset > total) {
        if (io.close) io.close(io.ctx);
        return refuse(r, DC_ERR_REQ_MALFORMED, out);
    }
    uint32_t want = (uint32_t)((total - offset > REPLICA_READ_MAX)
                                   ? REPLICA_READ_MAX : (total - offset));
    uint8_t *buf = (uint8_t *)malloc(want ? want : 1);
    if (!buf) { if (io.close) io.close(io.ctx); return BJ_ERR_OOM; }
    uint32_t at = 0;
    while (!e && at < want) {
        int64_t got = io.read(io.ctx, offset + at, buf + at, want - at);
        if (got <= 0) { e = got < 0 ? (int)got : BJ_ERR_EOF; break; }
        at += (uint32_t)got;
    }
    if (io.close) io.close(io.ctx);
    if (e) { free(buf); return e; }   /* an I/O failure here is the server's trouble, not a refusal */

    bj_builder *b = bj_builder_new();
    if (!b) { free(buf); return BJ_ERR_OOM; }
    e = bj_begin_object(b);
    if (!e) e = bj_put_key(b, (const uint8_t *)"ok", 2);
    if (!e) e = bj_put_bool(b, 1);
    if (!e) e = bj_put_key(b, (const uint8_t *)"data", 4);
    if (!e) e = bj_put_binary(b, buf, want);
    if (!e) e = bj_put_key(b, (const uint8_t *)"eof", 3);
    if (!e) e = bj_put_bool(b, offset + want >= total);
    if (!e) e = bj_put_key(b, (const uint8_t *)"size", 4);
    if (!e) e = bj_put_int(b, (int64_t)total);
    if (!e) e = bj_end_object(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t n = 0;
        const uint8_t *d = bj_builder_data(b, &n);
        e = d ? dbuf_put(out, d, n) : BJ_ERR_STATE;
    }
    bj_builder_free(b);
    free(buf);
    return e;
}

/* ---- transferLeadership (raft_node.h's rn_transfer) ---------------------
 *
 * The client wire's handle on the section 3.10 flow: the leader brings
 * `to` fully up to date, tells it to stand NOW, and the answer comes
 * back once leadership has actually moved -- or the node gives up at
 * its deadline and says so (-75). The node owns the whole of that; this
 * side parses the request, holds the asker, and fences new reads and
 * writes toward the target while leadership is in the air.
 */

static int answer_ok(dbuf *out) {
    bj_builder *b = bj_builder_new();
    if (!b) return BJ_ERR_OOM;
    int e = bj_begin_object(b);
    if (!e) e = bj_put_key(b, (const uint8_t *)"ok", 2);
    if (!e) e = bj_put_bool(b, 1);
    if (!e) e = bj_end_object(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t len = 0;
        const uint8_t *d = bj_builder_data(b, &len);
        e = d ? dbuf_put(out, d, len) : BJ_ERR_STATE;
    }
    bj_builder_free(b);
    return e;
}

static int transfer_submit(replica *r, pending *p, uint64_t client,
                           const uint8_t *req, size_t len, dbuf *out) {
    if (!replica_is_leader(r)) {
        int e = refuse(r, DC_ERR_NOT_LEADER, out);
        return e ? e : 0;
    }

    const uint8_t *v; size_t vlen; int found = 0;
    if (obj_get_field(req, len, (const uint8_t *)"to", 2, &v, &vlen, &found)) {
        int e = refuse(r, DC_ERR_REQ_MALFORMED, out);
        return e ? e : 0;
    }
    if (!found) {
        int e = refuse(r, DC_ERR_REQ_MISSING_FIELD, out);
        return e ? e : 0;
    }
    cur c = { v, vlen, 0 };
    uint64_t to = 0;
    if (read_u64(&c, &to) != BJ_OK || !to) {
        int e = refuse(r, DC_ERR_REQ_MALFORMED, out);
        return e ? e : 0;
    }

    /* Transfer to self: leadership is already exactly there. */
    if (to == r->self_id) {
        int e = answer_ok(out);
        return e ? e : 0;
    }

    /* One at a time, the serialization rule membership changes follow.
     * The refusal points at the TARGET already in flight: that is where
     * leadership is headed, and where the asker should look. */
    if (rn_transfer_target(r->node)) {
        int e = refuse_toward(r, DC_ERR_NOT_LEADER, rn_transfer_target(r->node), out);
        return e ? e : 0;
    }

    int e = rn_transfer(r->node, to);
    if (e == RAFT_ERR_PEER || e == RAFT_ERR_BUSY) {
        e = refuse(r, e, out);
        return e ? e : 0;
    }
    if (e == BJ_ERR_STATE) {    /* lost leadership between the checks */
        e = refuse(r, DC_ERR_NOT_LEADER, out);
        return e ? e : 0;
    }
    if (e) return e;

    p->used = 1;
    p->client = client;
    p->token = 0;
    p->done = 0;
    r->transfer_waiter = p;
    /* A target that was already current has a TimeoutNow in the outbox
     * NOW; one that was not has the entries that close its gap. */
    e = flush_out(r);
    return e ? e : 1;
}

int replica_submit(replica *r, uint64_t client, const uint8_t *req, size_t len,
                   dbuf *out) {
    if (!r) return BJ_ERR_STATE;

    pending *p = NULL;
    for (int i = 0; i < REPLICA_MAX_PENDING; i++)
        if (!r->waiting[i].used) { p = &r->waiting[i]; break; }
    if (!p) { int e = refuse(r, DC_ERR_TOO_MANY_CLIENTS, out); return e ? e : 0; }

    /*
     * What the request DOES, before any of it is done. Both branches
     * below need to know, and asking first is what lets a follower
     * refuse without touching anything: it used to plan the write, find
     * out it could not take it, and abandon the plan -- which had
     * already CREATED the database directory the request named. A member
     * that cannot take a write has no business making a directory for
     * one.
     */
    int kind = DBS_REQ_NONE;
    dbi_request_kind(req, len, &kind);

    if (kind == DBS_REQ_STATUS) { int e = replica_status(r, out); return e ? e : 0; }

    /* Per-member, before the leader check (db_session.h says why). */
    if (kind == DBS_REQ_SNAPSHOT) {
        int e;
        if (req_op_is(req, len, "snapshot"))            return snapshot_take_now(r, p, client, out);
        else if (req_op_is(req, len, "latestSnapshot")) e = snapshot_answer_latest(r, out);
        else                                            e = snapshot_read_file(r, req, len, out);
        return e ? e : 0;
    }

    if (kind == DBS_REQ_TRANSFER) return transfer_submit(r, p, client, req, len, out);

    /*
     * Before the role check AND the transfer fence: a stale read takes
     * no barrier and proposes nothing, so neither gate protects
     * anything on its path -- and staying open through elections and
     * transfers is half of what the flag is for.
     */
    if (kind == DBS_REQ_READ && req_reads_stale(req, len))
        return submit_read_stale(r, p, client, req, len, out);

    if (kind == DBS_REQ_READ || kind == DBS_REQ_WRITE) {
        if (!replica_is_leader(r)) {
            /*
             * Reads as well as writes. A follower is behind by at least
             * a round trip and cannot tell by how much, so an answer
             * from it is staleness presented as authority
             * (docs/replicaton-roadmap.md, the step 6 decision).
             * `stale: true` is the client waiving exactly that, and it
             * was routed above before this check.
             */
            int e = refuse(r, DC_ERR_NOT_LEADER, out);
            return e ? e : 0;
        }
        if (rn_transfer_target(r->node)) {
            /*
             * Leadership is in the air (transfer_submit): a write taken
             * now would be proposed by a node doing its best to stop
             * leading, and a read's barrier proven by a quorum it is
             * abdicating. Refused toward the TARGET, so rerouting
             * clients land where leadership is headed -- and if the
             * transfer times out instead, the fence lifts by itself.
             */
            int e = refuse_toward(r, DC_ERR_NOT_LEADER,
                                  rn_transfer_target(r->node), out);
            return e ? e : 0;
        }
    }
    if (kind == DBS_REQ_READ) return submit_read(r, p, client, req, len, out);

    /*
     * A request that unmakes files, performed rather than logged: `compact`
     * rewrites a collection into fresh files and deletes the old ones
     * without ever reaching the log, so the apply-side drain never sees it.
     * The logged ones are drained again there -- once here for this
     * member's own client, once there for every member replaying it -- and
     * draining twice costs a comparison against zero.
     */
    if (r->readers && dbi_request_wrecks_files(req, len)) {
        int de = replica_wait_reads_idle(r, REPLICA_DRAIN_UNMAKE);
        if (de) return de;
    }

    /*
     * The plan -- and `compact`, which dbi_propose PERFORMS rather than
     * logs -- touches live trees, so the writer parks for it. A plan
     * made against a state some committed entries have not reached yet
     * is already today's contract (the pump is budgeted), and it cannot
     * diverge anybody: what replicates is the plan's COMMANDS, the same
     * bytes on every member.
     */
    engine_pause(r);
    dbuf cmds = {0};
    uint64_t token = 0;
    int e = dbi_propose(r->inst, client, req, len, &token, &cmds, out);
    engine_resume(r);
    if (e) { dbuf_free(&cmds); return e; }
    if (!token) { dbuf_free(&cmds); return 0; }   /* a ping, or a refusal */

    p->used = 1;
    p->client = client;
    p->token = token;
    p->done = 0;
    e = propose_batch(r, p, &cmds);
    dbuf_free(&cmds);
    if (e) {
        engine_pause(r);
        dbi_abandon(r->inst, token);
        engine_resume(r);
        pending_release(p);
        /* A batch the node cannot track is a REFUSAL, not a transport
         * failure: nothing was appended, the previous state stands
         * exactly as it was, and the connection survives to be told so. */
        if (e == DC_ERR_BATCH_TOO_LARGE) {
            int re = refuse(r, e, out);
            return re ? re : 0;
        }
        return e;
    }
    /* Nothing of this request's is in `out` (dbi_propose writes there
     * only when it answers outright, and then token is 0) -- and what IS
     * there belongs to earlier pipelined requests, so it is left alone:
     * the zeroing that used to be here ate a ping's answer whenever one
     * shared a read() with a write, and every later answer on the
     * connection paired one request early. The write's own answer comes
     * later, through replica_ready. */
    /* The AppendEntries the proposal queued goes NOW, not on the next
     * tick: a write that waits a tick for its own replication to start
     * has added the tick interval to every write in the cluster. */
    e = flush_out(r);
    return e ? e : 1;
}

/*
 * One batch has finished. Either the request wants another trip to the
 * log -- a bulkWrite planning its next operation against what this one
 * just did -- or its answer is ready.
 */
/*
 * Stamp a finished write's answer with the log index its entries
 * reached: `at: <n>`, spliced in beside whatever the operation itself
 * answered.
 *
 * NOT `commit`, which `ping` already uses for a different fact -- that
 * member's own commit index. One name for two quantities is how a
 * client ends up putting a floor under a read because it once said
 * hello.
 *
 * THIS IS THE HALF OF READ-YOUR-WRITES THE SERVER OWES. A follower
 * serving a stale read has no way to know which writes the asking
 * client has already been told about -- so the client is told, in the
 * one place it cannot miss, and hands the number back on the reads
 * that must not appear to go backwards (`after`, submit_read_stale).
 *
 * Rebuilt rather than appended to: a binjson object carries its field
 * count in its header, so a field cannot be bolted onto the end of an
 * encoded one. Every field is copied through by raw bytes, which
 * neither parses nor re-encodes the values the operation produced --
 * an answer holding a document must come back byte-identical.
 *
 * Only the replicated path reaches here. An unreplicated server has no
 * log index to report and no follower that could be behind one, so its
 * answers keep exactly the shape they always had.
 */
static int stamp_at(dbuf *answer, uint64_t at) {
    cur c = { answer->data, answer->len, 0 };
    uint32_t count = 0;
    if (object_begin(&c, &count) != BJ_OK) return BJ_OK;   /* not an object: leave it */

    bj_builder *b = bj_builder_new();
    if (!b) return BJ_ERR_OOM;
    int e = bj_begin_object(b);
    for (uint32_t i = 0; i < count && !e; i++) {
        const uint8_t *kp; uint32_t klen;
        if (take_key(&c, &kp, &klen) != BJ_OK) { e = BJ_ERR_STATE; break; }
        size_t vstart = c.pos;
        if (skip_value(&c) != BJ_OK) { e = BJ_ERR_STATE; break; }
        /* An answer that already says `at` is not overwritten twice:
         * the first stamp is the one that is true. */
        if (klen == 2 && memcmp(kp, "at", 2) == 0) { bj_builder_free(b); return BJ_OK; }
        e = bj_put_key(b, kp, klen);
        if (!e) e = bj_put_raw(b, c.d + vstart, (uint32_t)(c.pos - vstart));
    }
    if (!e) e = bj_put_key(b, (const uint8_t *)"at", 2);
    if (!e) e = bj_put_int(b, (int64_t)at);
    if (!e) e = bj_end_object(b);
    if (!e) e = bj_builder_error(b);
    if (!e) {
        size_t len = 0;
        const uint8_t *d = bj_builder_data(b, &len);
        if (!d) e = BJ_ERR_STATE;
        else { answer->len = 0; e = dbuf_put(answer, d, len); }
    }
    bj_builder_free(b);
    return e;
}

/* A write whose leader is gone. What it is told is what can be shown: that
 * it did not happen, if a different leader's entries stand where all of
 * its would have, and otherwise that it may have. */
static int lost(replica *r, pending *p) {
    abandon_paused(r, p->token);
    p->answer.len = 0;
    int e = refuse(r, p->landed ? DC_ERR_WRITE_UNKNOWN : DC_ERR_WRITE_LOST, &p->answer);
    p->done = 1;
    return e;
}

static int advance(replica *r, pending *p) {
    /*
     * THE ROUND MAY NOT BE FULLY APPENDED YET. A wave settled; if the round
     * has commands left, the next wave goes out and dbs_step waits -- it
     * takes one index and one result per command of the plan it handed over
     * and would refuse a partial list (BJ_ERR_RANGE), which is exactly the
     * check that catches a caller replicating something other than what it
     * was given.
     */
    if (p->n < p->total) {
        p->wave_due = 1;
        return BJ_OK;
    }

    dbuf cmds = {0};
    uint64_t next = 0;
    p->answer.len = 0;
    for (uint32_t i = 0; i < p->n; i++) {
        p->view[i].data = p->results[i].data;
        p->view[i].len = (uint32_t)p->results[i].len;
    }
    /* The session's next pass plans against live trees. Its OWN entries
     * are all applied and reaped -- that is what the settlement that
     * called this means -- but other requests' may be inside the writer,
     * so it parks for the step. */
    engine_pause(r);
    int e = dbi_step(r->inst, p->token, p->indices, p->view, p->n, &next, &cmds, &p->answer);
    engine_resume(r);
    if (e) { dbuf_free(&cmds); return e; }
    if (!next) {
        dbuf_free(&cmds);
        /* Stamped even when the operation itself REFUSED (a duplicate
         * key, say): the entries were proposed and the log did move, so
         * a later read that must not go backwards has to clear this
         * index too. */
        e = stamp_at(&p->answer, p->last);
        p->done = 1;
        return e;
    }

    p->token = next;
    if (!replica_is_leader(r)) {    /* there is more to do, and not here */
        dbuf_free(&cmds);
        return lost(r, p);
    }
    e = propose_batch(r, p, &cmds);
    dbuf_free(&cmds);
    if (e == DC_ERR_BATCH_TOO_LARGE) {
        /* Mid-request -- a bulkWrite whose next OPERATION plans more
         * entries than the node can track. The operations already
         * applied stay applied, exactly as they do for any mid-list
         * failure; what this one cannot do is report them, because a
         * refusal has no result to carry them in. The refusal names the
         * rule, and the caller re-reads to learn where the list got to. */
        abandon_paused(r, p->token);
        p->answer.len = 0;
        e = refuse(r, DC_ERR_BATCH_TOO_LARGE, &p->answer);
        p->done = 1;
        return e;
    }
    if (e) abandon_paused(r, p->token);
    return e;
}

/* One entry of a write has settled; the wave has when its last one does. */
static int settled(replica *r, pending *p, uint64_t index, int how) {
    if (how != RN_SETTLED_LOST) p->landed = 1;
    if (index != p->last) return BJ_OK;
    return how == RN_SETTLED_KEPT ? advance(r, p) : lost(r, p);
}

/* One field of one row of the resumer's [{d, c, name}] scan. */
static int build_row_str(const uint8_t *row, size_t row_len, const char *key,
                         const uint8_t **s, uint32_t *slen) {
    const uint8_t *v; size_t vlen; int found = 0;
    if (obj_get_field(row, row_len, (const uint8_t *)key, (uint32_t)strlen(key),
                      &v, &vlen, &found) || !found) return BJ_ERR_STATE;
    cur c = { v, vlen, 0 };
    return take_string(&c, s, slen);
}

/* The resumer's row `at`, or an error once the array runs out. */
static int build_row(const dbuf *builds, uint32_t at,
                     const uint8_t **row, size_t *row_len) {
    cur c = { builds->data, builds->len, 0 };
    uint32_t count = 0;
    int e = array_begin(&c, &count);
    if (e) return e;
    if (at >= count) return BJ_ERR_RANGE;
    for (uint32_t i = 0; i < at; i++) if ((e = skip_value(&c))) return e;
    size_t start = c.pos;
    if ((e = skip_value(&c))) return e;
    *row = c.d + start;
    *row_len = c.pos - start;
    return BJ_OK;
}

/*
 * Drive at most ONE resumed-build step per tick (see the struct's
 * comment for why this exists at all). The pacing is the wave's: a
 * chunk is proposed from the tick, its apply happens through the
 * ordinary pump, and the next is proposed only after the catalog has
 * been asked whether the build still needs one.
 */
/*
 * Notice a leadership transition, WHEREVER it is noticed first. The tick
 * sees one on its next pass, but leadership can arrive mid-pass -- a vote
 * reply inside serve_peers -- and a linearizable read taken later in the
 * same pass must not serve under the previous term's floor. So the read
 * path asks too, and whichever asks first does the bookkeeping once.
 */
static void note_role(replica *r) {
    int lead = replica_is_leader(r);
    if (lead && !r->was_leader) {
        /* The term's linearizable floor (see the field): everything any
         * previous leader can have acknowledged sits at or below the
         * log as it stands right now. */
        r->lin_floor = elog_last_index(r->log);
        /* Freshly leading -- but the resumer's scan reads the CATALOGS,
         * and this member's pump may not have applied the old leader's
         * begin yet. A scan taken now would miss it and idle forever, so
         * it waits for applied to reach commit: the term-start NOOP
         * commits and applies quickly, and everything before it (the
         * begin, the chunks that made it) has applied by then too. */
        r->builds_scan_due = 1;
        r->builds.len = 0;
        r->builds_n = r->builds_at = 0;
        r->build_inflight = 0;
    }
    r->was_leader = lead;
    if (!lead) r->builds_scan_due = 0;
}

static void resume_builds(replica *r) {
    note_role(r);
    if (!r->was_leader) return;

    if (r->builds_scan_due) {
        if (r->applied < rn_commit_index(r->node)) return;
        r->builds_scan_due = 0;
        /* A failure to scan is a resumer that stays idle until the next
         * leadership change, never a halted member -- the builds are not
         * lost, only not yet driven. */
        if (dbi_building_indexes(r->inst, &r->builds) == BJ_OK) {
            cur c = { r->builds.data, r->builds.len, 0 };
            if (array_begin(&c, &r->builds_n) != BJ_OK) r->builds_n = 0;
            if (r->builds_n) {
                fprintf(stderr, "replica: resuming %u staged index build(s)\n",
                        r->builds_n);
                fflush(stderr);
            }
        }
    }
    if (r->builds_at >= r->builds_n) return;

    /* A chunk is in flight: wait for the pump to bring it home. */
    if (r->build_inflight) {
        if (r->applied < r->build_inflight) return;
        r->build_inflight = 0;
    }

    const uint8_t *row; size_t row_len;
    const uint8_t *d, *cl, *nm; uint32_t dlen, cllen, nmlen;
    if (build_row(&r->builds, r->builds_at, &row, &row_len) ||
        build_row_str(row, row_len, "d", &d, &dlen) ||
        build_row_str(row, row_len, "c", &cl, &cllen) ||
        build_row_str(row, row_len, "name", &nm, &nmlen)) {
        /* A row this build cannot read is a row it cannot drive. */
        r->builds_at++;
        return;
    }

    /* A catalog read, and other requests' entries may be inside the
     * writer -- the scan above ran drained (applied == commit), but this
     * per-chunk poll does not. */
    engine_pause(r);
    int still = dbi_index_building(r->inst, (const char *)d, dlen,
                                   (const char *)cl, cllen, nm, nmlen);
    engine_resume(r);
    if (!still) {
        r->builds_at++;                 /* finished, aborted, or dropped */
        return;
    }

    dbuf entry = {0};
    if (dbi_chunk_entry((const char *)d, dlen, (const char *)cl, cllen,
                        nm, nmlen, r->index_chunk, &entry) != BJ_OK) {
        dbuf_free(&entry);
        r->builds_at++;
        return;
    }
    const uint8_t *pv[1] = { entry.data };
    uint32_t lv[1] = { (uint32_t)entry.len };
    uint64_t idx[1] = { 0 };
    uint32_t got = 0;
    int e = rn_propose_batch(r->node, EL_NORMAL, pv, lv, 1, idx, &got);
    dbuf_free(&entry);
    /* A full await table is not a failure: the tick retries. */
    if (!e && got == 1) r->build_inflight = idx[0];
}

int replica_tick(replica *r, uint64_t now) {
    if (!r) return BJ_ERR_STATE;

    if (r->stage) sc_step(r->stage, REPLICA_SNAP_SLICE);
    int snap_e = snap_pump(r, now);
    if (snap_e) return snap_e;

    /*
     * ONE WAVE PER TICK, for every request working through a round. This is
     * where a long write yields: the wave that just settled put the loop
     * back into poll, whatever arrived there has been served, and now the
     * next 64 commands go out. A round of 20,000 documents is 313 waves and
     * 313 trips through the poll loop, which is the difference between
     * blocking every reader for four seconds and not.
     */
    /* Staged builds a dead leader left behind: at most one chunk per
     * tick, the same pacing the waves below get. */
    resume_builds(r);

    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->done || !p->wave_due) continue;
        p->wave_due = 0;
        int we = replica_is_leader(r) ? propose_wave(r, p) : lost(r, p);
        if (we == DC_ERR_BATCH_TOO_LARGE) {
            /* Every slot is held by other requests and none of this one's
             * remains in flight, so no settlement is coming to wake it.
             * What has been applied stays applied -- the same as any
             * mid-list failure -- and the refusal says so. */
            abandon_paused(r, p->token);
            p->answer.len = 0;
            we = refuse(r, DC_ERR_BATCH_TOO_LARGE, &p->answer);
            p->done = 1;
        }
        if (we) return we;
    }

    int e = rn_tick(r->node, (int64_t)now, rnd01(r));
    if (e) return e;
    e = flush_out(r);            /* heartbeats, and any election it started */
    if (e) return e;
    e = serve_peers(r);          /* and everything the peers have said back */
    if (e) return e;

    /* Twice around: applying raises settlements, and a settlement can
     * propose the next batch of a stepped request, which commits (in a
     * group of one) and needs applying in its turn. */
    for (int round = 0; round < 2; round++) {
        e = apply_committed(r);
        if (e) return e;

        uint32_t n = rn_effect_count(r->node);
        for (uint32_t i = 0; i < n; i++) {
            int kind = rn_effect_kind_at(r->node, i);
            if (kind == RN_EFFECT_NEEDS_SNAPSHOT) {
                /* The log DOES compact now (snap_pump), so a
                 * peer below the base is an expected state -- and the
                 * node serves it an install from the store, so this
                 * effect fires only when there is no adopted generation
                 * to serve FROM (a crash swept it, a disk lost it).
                 * That peer is stuck until a snapshot commits, and it
                 * is said out loud rather than ignored. */
                if (!r->said_no_snapshot) {
                    r->said_no_snapshot = 1;
                    fprintf(stderr, "replica: peer %llu needs a snapshot and this build"
                                    " serves none\n",
                            (unsigned long long)rn_effect_arg(r->node, i));
                    fflush(stderr);
                }
                continue;
            }
            if (kind == RN_EFFECT_PROMOTE) {
                e = promote(r, rn_effect_arg(r->node, i));
                if (e) return e;
                continue;
            }
            if (kind == RN_EFFECT_TRANSFER) {
                /* The transfer ended: leadership left (flag 1) or the
                 * node gave up at its deadline (flag 0). Either way the
                 * asker -- if it is still on the wire -- gets its
                 * answer, and the fence is already down (the node
                 * disarmed before emitting). */
                pending *tp = r->transfer_waiter;
                r->transfer_waiter = NULL;
                if (!tp) continue;
                tp->answer.len = 0;
                e = rn_effect_flag(r->node, i)
                        ? answer_ok(&tp->answer)
                        : refuse(r, DC_ERR_TRANSFER_FAILED, &tp->answer);
                if (e) return e;
                tp->done = 1;
                continue;
            }
            if (kind != RN_EFFECT_SETTLED) continue;
            pending *p = pending_find(r, rn_effect_arg(r->node, i));
            if (!p) continue;   /* nobody is waiting on it any more */
            e = settled(r, p, rn_effect_arg(r->node, i), rn_effect_flag(r->node, i));
            if (e) return e;
        }
        rn_effects_clear(r->node);
        /* A settlement can propose the next batch of a stepped request,
         * which is an AppendEntries with somewhere to go. */
        e = flush_out(r);
        if (e) return e;
    }

    /*
     * Reads parked on the term's floor (submit_read): performed the
     * moment `applied` covers it, or finished by the refusal their
     * barrier's loss already wrote. BEFORE the barrier sweep, so a read
     * whose floor and proof both arrived this tick goes out in one.
     */
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->done || !p->wait_floor) continue;
        if (p->stale) {
            /* The barrier lost and its refusal is the final answer;
             * there is nothing left to perform. */
            p->wait_floor = 0;
            p->answered = 1;
            read_maybe_done(p);
            continue;
        }
        if (!replica_is_leader(r) || r->lin_floor != p->wait_floor) {
            /* Deposed while it waited. A barrier still held was lost with
             * the leadership, and the sweep below refuses it; one already
             * proved vouched for the leader this member no longer is. Read
             * now, it could show a write the new leader has yet to apply,
             * and the next read there would go backwards. */
            if (p->barrier) continue;
            p->answer.len = 0;
            e = refuse(r, DC_ERR_NOT_CURRENT, &p->answer);
            if (e) return e;
            p->wait_floor = 0;
            p->stale = 1;
            p->answered = 1;
            read_maybe_done(p);
            continue;
        }
        if (r->applied < p->wait_floor) continue;
        p->wait_floor = 0;
        p->answer.len = 0;
        dbuf cmds = {0};
        uint64_t token = 0;
        engine_pause(r);
        int pe = dbi_propose(r->inst, p->client, p->parked.data, p->parked.len,
                             &token, &cmds, &p->answer);
        engine_resume(r);
        dbuf_free(&cmds);
        if (token) { abandon_paused(r, token); if (!pe) pe = BJ_ERR_STATE; }
        if (pe) {
            /* The read could not be performed at all: the refusal is
             * the answer, built here where every other refusal is. */
            p->answer.len = 0;
            pe = refuse(r, pe, &p->answer);
            if (pe) return pe;
        }
        p->answered = 1;
        read_maybe_done(p);
    }

    /*
     * And the reads waiting to be shown. Every barrier reaches one of
     * three ends -- confirmed, lost with the leadership, or expired
     * because a quorum went quiet -- so a client holding a read is never
     * holding it forever, which is the whole of what this table owes.
     */
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->done || !p->barrier) continue;
        int st = rn_read_state(r->node, p->barrier);
        if (!st) continue;
        if (st < 0) {
            /* The answer was built; it just cannot be shown to be
             * current, and showing it anyway is the one thing a read
             * must not do. */
            p->answer.len = 0;
            e = refuse(r, DC_ERR_NOT_CURRENT, &p->answer);
            if (e) return e;
            /* An offloaded read may not have its answer yet. Recording
             * that the refusal is the final one is what stops the reader
             * thread's answer -- perfectly correct, merely unprovable --
             * overwriting it when it lands. */
            p->stale = 1;
        }
        rn_read_release(r->node, p->barrier);
        p->barrier = 0;
        /* An offloaded read has a second condition; every other pending
         * here is finished by this settlement alone. */
        if (p->offloaded) read_maybe_done(p);
        else p->done = 1;
    }

    /*
     * An effect this node had no room to report. There is no way to
     * recover what was not said and every kind here is actionable, so
     * carrying on would mean acting on a picture known to be incomplete
     * (raft_node.h's rn_effects_lost says exactly this).
     */
    return rn_effects_lost(r->node) ? BJ_ERR_STATE : BJ_OK;
}

static pending *pending_by_read_seq(replica *r, uint64_t seq) {
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (p->used && p->offloaded && p->read_seq == seq) return p;
    }
    return NULL;
}

int replica_reap_reads(replica *r) {
    if (!r || !r->readers) return BJ_OK;
    rdpool_drain_wake(r->readers);
    for (;;) {
        uint64_t client = 0, seq = 0;
        int rc = 0, have = 0;
        dbuf answer = {0};
        int e = rdpool_reap(r->readers, &client, &seq, &rc, &answer, &have);
        if (e) { dbuf_free(&answer); return e; }
        if (!have) return BJ_OK;

        pending *p = pending_by_read_seq(r, seq);
        if (!p) {
            /* The client hung up while its read was running, and
             * replica_drop_client gave the slot back. The scan still
             * happened -- there is simply nobody to tell. */
            dbuf_free(&answer);
            continue;
        }
        if (!p->stale) {
            p->answer.len = 0;
            if (answer.len) e = dbuf_put(&p->answer, answer.data, answer.len);
            else {
                /*
                 * dbs_read could not build a response at all (OOM, or a
                 * request it should never have been handed). Rendered
                 * HERE rather than on the worker, so every refusal this
                 * server sends is built by the same code on the same
                 * thread as every other.
                 */
                e = refuse(r, rc ? rc : BJ_ERR_STATE, &p->answer);
            }
        }
        dbuf_free(&answer);
        if (e) return e;
        p->answered = 1;
        read_maybe_done(p);
    }
}

int replica_read_wake_fd(const replica *r) {
    return r ? rdpool_wake_fd(r->readers) : -1;
}

int replica_write_wake_fd(const replica *r) {
    return r ? wr_wake_fd(r->writer) : -1;
}

int replica_streams_pending(replica *r) {
    if (!r) return 0;
    /* Without a writer nothing races the queues and the question is
     * answered directly, exactly as it always was. */
    if (!r->writer) return dbi_stream_pending(r->inst);
    return r->events_hint || wr_events(r->writer);
}

void replica_streams_note(replica *r) {
    if (!r) return;
    /* Under the caller's pause: the queues are quiet, so what they say
     * now is what both halves of the hint should say -- a stream held
     * back by the transport's high-water mark keeps the hint up, or its
     * events would sleep until the next unrelated apply. */
    int still = dbi_stream_pending(r->inst);
    r->events_hint = still;
    if (r->writer) wr_events_set(r->writer, still);
}

void replica_pause_applies(replica *r)  { if (r) engine_pause(r); }
void replica_resume_applies(replica *r) { if (r) engine_resume(r); }

int replica_drain_applies(replica *r) {
    if (!r || !r->writer) return BJ_OK;
    /* Wait out and DELIVER everything handed to the writer -- the same
     * never-discard rule the reader drain states -- without walking any
     * further into the log: what is coming next may be exactly the
     * install this drain is clearing the way for. */
    int e = BJ_OK;
    while (!e && wr_unapplied(r->writer) > 0) {
        wr_wait_applied(r->writer);
        e = pump_reap(r);
    }
    if (!e) e = pump_reap(r);
    return e;
}

int replica_reads_in_flight(const replica *r) {
    return r ? rdpool_inflight(r->readers) : 0;
}

int replica_wait_reads_idle(replica *r, replica_drain_why why) {
    if (!r || !r->readers) return BJ_OK;
    /* Recorded BEFORE the wait, and only when there is something to wait
     * for: this is the seam a test reads to know the barrier was reached.
     * An install is counted twice over -- in the totals and on its own --
     * because it is the rarest of the three and the largest, so a run that
     * drained a thousand drops and no installs must not look covered. */
    int waiting_for = rdpool_inflight(r->readers);
    if (waiting_for > 0) {
        r->drain_waits++;
        r->drained_reads += (uint64_t)waiting_for;
        if (why == REPLICA_DRAIN_INSTALL) {
            r->install_drains++;
            r->install_drained_reads += (uint64_t)waiting_for;
        }
    }
    /*
     * Every outstanding read is WAITED FOR AND DELIVERED, not abandoned.
     * The drain exists so a file can be unmade safely, and a read already
     * performed against the state as it was is a perfectly good answer --
     * throwing it away would leave its client waiting on a reply that was
     * built and dropped, with its connection held owed forever.
     *
     * Terminates because reads are only submitted from this thread, which is
     * inside this loop: the count can fall and cannot rise.
     */
    while (rdpool_inflight(r->readers) > 0) {
        rdpool_wait_completion(r->readers);
        int e = replica_reap_reads(r);
        if (e) return e;
    }
    return BJ_OK;
}

int replica_ready(replica *r, uint64_t *client, dbuf *out, int *have) {
    *have = 0;
    if (!r) return BJ_ERR_STATE;
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || !p->done) continue;
        int e = dbuf_put(out, p->answer.data, p->answer.len);
        if (e) return e;
        *client = p->client;
        *have = 1;
        pending_release(p);
        return BJ_OK;
    }
    return BJ_OK;
}

void replica_drop_client(replica *r, uint64_t client) {
    if (!r) return;
    for (int i = 0; i < REPLICA_MAX_PENDING; i++) {
        pending *p = &r->waiting[i];
        if (!p->used || p->client != client) continue;
        /* A read holds a barrier and no plan; a write holds a plan and
         * no barrier; a transfer waiter holds neither -- the transfer
         * itself is the node's and proceeds, its answer now has nowhere
         * to go. Whatever was held is given back. */
        if (r->transfer_waiter == p) r->transfer_waiter = NULL;
        if (p->barrier) rn_read_release(r->node, p->barrier);
        else if (!p->done && p->token) abandon_paused(r, p->token);
        pending_release(p);
    }
}
