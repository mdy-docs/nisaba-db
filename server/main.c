/*
 * server/main.c — the database server's transport, and nothing else.
 *
 * See docs/db-server.md for the wire and the invariants. Everything this
 * file does is move bytes: read a request frame, hand it to dbs_handle, write
 * the response frame back. It does not know what an op is, what a
 * collection is, or what any field of either object means -- the same
 * rule the Raft transport has always held to, applied to this one.
 *
 * That is why it is small, and why the protocol is not tested here: the
 * grammar has its own tests in test/native/main.c, driven over buffers
 * with no socket and no port, and a round trip through this file proves
 * the wiring rather than the meaning.
 *
 * FRAMING IS THE FORMAT'S, NOT OURS
 *
 * A binjson object carries its own total size in its header, so a reader
 * takes nine bytes, asks bj_value_size how long the whole value is, and
 * reads the rest. There is no length prefix to disagree about and no
 * framing format to version.
 *
 * A frame that cannot be measured ends the CONNECTION rather than
 * producing an error response: a reader that has lost the frame boundary
 * cannot resynchronise, and answering would be pretending it had. Every
 * other refusal is a response (db_session.h), because those are answers
 * to a question that arrived intact.
 *
 * TWO TRANSPORTS, ONE SERVER
 *
 *   --stdio     frames on stdin/stdout. Works on every target, including
 *               wasm32-wasip1 and Node's WASI host, which have no
 *               sockets at all -- so the same binary is testable
 *               everywhere the engine builds.
 *   (default)   a TCP listener. Needs sockets, which means wasm32-wasip2
 *               or native; see build/build-server.sh.
 *
 * ONE PROCESS PER DATA DIRECTORY, and the directory is "." -- the
 * preopen, under WASI, and the working directory natively. The process
 * owns it for its lifetime. That is the whole answer to concurrent
 * writers: wasi-filesystem has no locking to arbitrate them with, so
 * there is never more than one.
 *
 * THE HOST CHOOSES IT, NOT THIS PROCESS. `wasmtime run --dir DIR::.`
 * grants exactly one directory and names it "."; a --dir flag HERE
 * would be a second place the same fact is decided, on the same command
 * line as the host's own (they were even spelled the same). So there
 * isn't one: point the host at the directory, or cd into it.
 *
 * MANY CONNECTIONS, ONE AT A TIME THROUGH THE ENGINE. poll() over the
 * listener and every accepted socket; whichever is ready is served, and
 * a client that holds a connection open without asking anything costs a
 * table slot and nothing else. There is one engine: dbs_handle runs to
 * completion for one request before the next is looked at, so the
 * database sees exactly the serial stream it saw when there was one
 * connection. What changed is who has to wait for whom. The two threads
 * a replicated native server does run -- readers for long scans
 * (server/readers.h) and the writer for committed applies
 * (server/writer.h) -- never overlap the engine with this loop: views,
 * drains and the boundary pause are the whole of that story, told in
 * those headers.
 *
 * That means the sockets are non-blocking and a connection carries state
 * -- the bytes of a request that has only partly arrived, and the bytes
 * of a response that has only partly gone out. A blocking read would
 * hand one client the whole server again, which is the bug this replaced
 * (a test that held a connection open and then ran the CLI against the
 * same server hung until it was killed).
 *
 * BOUNDED, AND IT SAYS SO. --max-clients (default and ceiling
 * MAX_CLIENTS) is a fixed table, refused explicitly when full, for the
 * reason every other table in this codebase is: a server that grows one
 * per client has a failure mode nobody tests. A connection arriving at
 * the cap is ACCEPTED and told -- {ok:false, code:-44, msg} in the shape
 * every other refusal arrives in -- rather than left in the listen
 * backlog, where it would be indistinguishable from a slow server.
 *
 * AND THE SLOTS COME BACK. --idle-timeout (60s; 0 disables) closes a
 * connection that has asked nothing for that long, with code -45 first
 * so the client learns why rather than seeing a bare disconnect. This is
 * about DEAD peers more than rude ones: a crashed client, a dropped NAT
 * mapping and a half-open socket all look exactly like an idle one to
 * TCP, and without a timer they hold their slots until the process
 * restarts. SO_KEEPALIVE is not the answer -- it defaults to hours, and
 * the knobs that shorten it are per-OS and not reliably there through
 * wasi-sockets.
 *
 * The timer measures SILENCE, not connectedness: it is reset when a
 * request is answered and when that answer has gone out, so a client
 * dribbling one byte at a time is closed like any other client that
 * asked nothing. A client that wants to stay warm sends {op:"ping"},
 * which is the one op that touches no collection.
 *
 * A clock, here, is legitimate: this is the transport. db.h keeps clocks
 * out of the ENGINE, which is why an insert's id is the caller's and not
 * C's, and nothing below this file learns what time it is. CLOCK_MONOTONIC
 * and a timed poll() were measured on all four hosts this ships to --
 * native, wasip1 under wasmtime and under Node's WASI host, and wasip2.
 */
/* POSIX before any header, the same way bjio_posix.c asks for it and for
 * the same reason: -std=c11 defines __STRICT_ANSI__, and a sysroot is
 * entitled to hide clock_gettime/CLOCK_MONOTONIC behind that. wasi-libc's
 * wasip2 headers do; its wasip1 headers do not, and neither does Darwin,
 * which is exactly how this class of thing reaches CI unnoticed. */
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
/* And one thing that is NOT in that POSIX: _SC_NPROCESSORS_ONLN, which
 * --read-threads is sized against, arrived only in Issue 8. Darwin hides
 * it behind _DARWIN_C_SOURCE, and asking for POSIX above is what hid it --
 * so the ask is widened here rather than the sizing being given up on. */
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE 1
#endif

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#if defined(NISABA_SOCKETS)
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#ifndef __wasi__
#include <sys/resource.h>
#endif
#endif

#include "db_session.h"
#include "db_instance.h"
#include "group.h"
#include "replica.h"
#include "readers.h"   /* SERVER_HAS_READ_THREADS */
#include "writer.h"    /* SERVER_HAS_WRITE_THREAD */
#include "root.h"
#include "peers.h"
#include "join.h"
#include "db_names.h"
#include "db_validate.h"   /* dc_strerror: a refusal says why, even here */
#include "bjio_posix.h"
#include "bjcursor.h"      /* walking dbi_list's answer in adopt_install */
#include "instns.h"        /* the root's namespace, one nesting level deep */
#include "binjson.h"
#include "dbuf.h"

/* The header that carries a value's own length: type byte, u32 size,
 * u32 count. Five would do -- the size is in the first five -- but nine
 * is the whole object header and reading it costs nothing. */
#define FRAME_HEADER 9

/* A request larger than this is refused as a framing error rather than
 * allocated. Bounded for the reason every other table here is: a server
 * that allocates whatever a client claims has a failure mode nobody
 * tests. */
#define FRAME_MAX (16u * 1024u * 1024u)

/* How many unsent bytes a connection may be holding before the loop
 * stops handing it change events. Not a limit on a RESPONSE -- a client
 * that asked for a million documents gets them -- but on how far ahead
 * of a slow reader the push side will run. */
#define OUT_HIGH_WATER (64u * 1024u)

#define DEFAULT_PORT 8097

/* Connections held at once. The ceiling AND the default: --max-clients
 * can only lower it, because the table is allocated once at startup and
 * the worst case a reader has to reason about is this number times the
 * largest frame in flight. */
#define MAX_CLIENTS 64

/*
 * The most reader threads --read-threads will run, whatever the machine.
 *
 * The BUILD's ceiling, and the only one that refuses rather than lowers:
 * the machine's own limit is applied to the number in main() (cpus - 2),
 * which is a runtime fact and cannot be a #define. This one is here so
 * that a nonsense number is a refusal at the flag rather than sixteen
 * threads' worth of buffers quietly allocated.
 *
 * Sized against MAX_CLIENTS too -- one deferred answer per connection
 * means no more reads can be in flight than there are connections, so
 * threads past that number can never all be busy at once. And every
 * thread costs: measured at ~2.3 MB each under a fresh $regex per read,
 * which is churn in a per-thread allocator rather than the ~19.5 KB
 * compiled-pattern cache regex.c accounts for.
 */
#define SERVER_MAX_READ_THREADS 16

/* Seconds of silence before a connection's slot is taken back; 0 turns
 * the timer off. Sixty is short enough that a dead peer does not hold a
 * slot for long and long enough that a warm client pinging on any sane
 * interval never notices. */
#define DEFAULT_IDLE_TIMEOUT 60

/*
 * How long one pass of the loop may spend WORKING before the idle timer
 * forgives every connection that much silence (see the end of the loop).
 *
 * A hundred milliseconds is far above an ordinary pass -- a point read is
 * 0.35ms and a whole scan of 50,000 documents is 11ms -- and far below the
 * shortest idle timeout anyone would set, so the accounting only moves when
 * something genuinely blocked the thread.
 */
#define PASS_FORGIVE_MS 100

/* A connection's buffers are reused between requests, but a client that
 * once sent a large frame should not hold that memory for the rest of
 * its life -- with MAX_CLIENTS of them, that is the difference between a
 * bounded server and a bounded-in-theory one. */
#define IDLE_BUFFER (64u * 1024u)

/* How long a request frame claims to be, from its header alone.
 *   0 = measured, *total set   1 = not enough bytes yet   -1 = unmeasurable
 * Unmeasurable ends the connection: a reader that has lost the frame
 * boundary cannot resynchronise, and answering would be pretending it
 * had. */
/*
 * Is this directory itself a database rather than a directory of them?
 *
 * It used to be one -- a server held ONE database and the preopen was
 * it. Silently reinterpreting such a directory as a root would open a
 * server with no databases in it standing on top of somebody's data, so
 * it is refused with the sentence that says what to do instead.
 */
static int root_holds_a_database(int dirfd) {
    return faccessat(dirfd, DC_CATALOG_FILE, F_OK, 0) == 0;
}

static int frame_total(const uint8_t *p, size_t len, size_t *total) {
    if (len < FRAME_HEADER) return 1;
    if (bj_value_size(p, len, 0, total) != BJ_OK) return -1;
    if (*total < FRAME_HEADER || *total > FRAME_MAX) return -1;
    return 0;
}

static int read_exact(int fd, uint8_t *p, size_t n) {
    size_t got = 0;
    while (got < n) {
        ssize_t r = read(fd, p + got, n - got);
        if (r == 0) return got == 0 ? 1 : -1;   /* 1 = clean EOF, -1 = torn */
        if (r < 0) { if (errno == EINTR) continue; return -1; }
        got += (size_t)r;
    }
    return 0;
}

static int write_all(int fd, const uint8_t *p, size_t n) {
    size_t put = 0;
    while (put < n) {
        ssize_t w = write(fd, p + put, n - put);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        put += (size_t)w;
    }
    return 0;
}

/*
 * Milliseconds on a monotonic clock -- not a wall clock, which can step
 * backwards over an NTP correction and would take a connection's slot
 * away for it. A clock that cannot be read stops instead of jumping: the
 * last reading is returned, so nothing times out, which is the safe
 * direction to fail in.
 *
 * Above the sockets guard because both transports need it now: the idle
 * timer is the listener's, but the Raft timers are the replica's, and a
 * --stdio server can be a replica too (it just has no peers to reach).
 */
static uint64_t now_ms(void) {
    static uint64_t last = 0;
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) return last;
    uint64_t ms = (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
    /*
     * NEVER BACKWARDS, and the invariant belongs here rather than in every
     * caller. This already tolerated a reading that could not be TAKEN by
     * returning the last one; it did not tolerate a reading that went
     * backwards, and every consumer above subtracts two of these into a
     * uint64_t. One inversion of a tenth of a second therefore does not
     * read as a small negative -- it reads as 2^64 milliseconds, which is
     * how the idle sweep came to judge fifteen busy connections silent for
     * 585 million years and close all of them in a single pass.
     *
     * A backwards jump of ~110ms is the only mechanism consistent with that
     * evidence: the sweep's own three readings are ordered by construction,
     * so no arithmetic here could have produced it. CLOCK_MONOTONIC is not
     * supposed to do it. This machine, running two sanitized soaks and a
     * six-target rebuild at once, appears to have done it anyway -- and a
     * server that drops every client when its clock hiccups is worse than
     * one that loses a tenth of a second of accounting.
     */
    if (ms < last) return last;
    last = ms;
    return last;
}


/*
 * Serve one connection until it closes or loses framing. Returns 0 on a
 * clean close, -1 otherwise -- neither is fatal to the server, because
 * one client's bad frame is not the next client's problem.
 */
static int serve(dbi *inst, replica *rep, int in_fd, int out_fd) {
    for (;;) {
        uint8_t head[FRAME_HEADER];
        int r = read_exact(in_fd, head, sizeof head);
        if (r == 1) return 0;
        if (r < 0) return -1;

        size_t total = 0;
        /* The header is exactly what frame_total needs, so it cannot come
         * back "wait for more" here -- one measurement, shared with the
         * socket path, which is the point of it being a function. */
        if (frame_total(head, sizeof head, &total) != 0) return -1;

        uint8_t *req = (uint8_t *)malloc(total);
        if (!req) return -1;
        memcpy(req, head, sizeof head);
        if (total > sizeof head &&
            read_exact(in_fd, req + sizeof head, total - sizeof head) != 0) {
            free(req);
            return -1;
        }

        dbuf res = {0};
        /* --stdio is one client by construction; it takes the first id. */
        int e = rep ? replica_submit(rep, 1, req, total, &res)
                    : dbi_handle(inst, 1, req, total, &res);
        free(req);
        if (e < 0) { dbuf_free(&res); return -1; }   /* no response was built */
        /*
         * A replicated write is not answered by the call that took it:
         * the entry has to commit and apply first. There is one client
         * here and nothing else for the process to do, so it turns the
         * clock until the answer exists -- which on a group of one is
         * immediately, and with peers is however long a quorum takes.
         */
        if (e == 1) {
            uint64_t owner = 0;
            int have = 0;
            for (int spin = 0; !have && spin < 100000; spin++) {
                if (replica_tick(rep, now_ms()) != 0) { dbuf_free(&res); return -1; }
                if (replica_ready(rep, &owner, &res, &have) != 0) { dbuf_free(&res); return -1; }
            }
            if (!have) { dbuf_free(&res); return -1; }
        }

        int w = write_all(out_fd, res.data, res.len);
        dbuf_free(&res);
        if (w != 0) return -1;

        /*
         * And whatever this client is owed as a watcher. There is no
         * poll here and nothing to be woken by -- --stdio is one client
         * by construction, so the only thing that ever happens is a
         * request -- which means events are delivered AFTER THE NEXT
         * REQUEST rather than as they occur. A watcher on this transport
         * that wants them promptly sends pings; docs/db-server.md says
         * so. The alternative would be a reader thread, and this file
         * has neither threads nor the wish for any.
         */
        for (;;) {
            dbuf frame = {0};
            int have = 0;
            replica_pause_applies(rep);
            int te = dbi_stream_take(inst, 1, &frame, &have);
            replica_resume_applies(rep);
            if (te != 0 || !have) {
                dbuf_free(&frame);
                break;
            }
            w = write_all(out_fd, frame.data, frame.len);
            dbuf_free(&frame);
            if (w != 0) return -1;
        }
    }
}

#if defined(NISABA_SOCKETS)

/*
 * One accepted client. `in` holds the bytes of a request that has only
 * partly arrived; `out` holds the bytes of responses that have only
 * partly gone out, with out_off marking how far. Both are empty between
 * requests, which is the state a connection spends nearly all its life
 * in -- 64 of these idle costs 64 file descriptors and two null
 * pointers each.
 */
typedef struct {
    int fd;
    uint64_t client;        /* never reused: cursors are owned by it */
    uint8_t *in;
    size_t in_len, in_cap;
    dbuf out;
    size_t out_off;
    uint64_t quiet_since;   /* monotonic ms; the idle timer's zero */
    /*
     * A request whose answer is not built yet -- a replicated write,
     * waiting on the log. While one is outstanding this connection is
     * not read from at all.
     *
     * ORDERING IS THE CONTRACT. src/db-server-client.js pairs answers
     * with requests by ARRIVAL ORDER, because there is no request id on
     * the wire and none is needed while every answer is built by the
     * call that took the request. A deferred one breaks exactly that:
     * the next request would be answered first, and the client would
     * hand a ping's `{ok:true}` back to whoever was waiting on the
     * write. (It did. A keepalive ping, twenty seconds into a write
     * that could not commit, came back as the insert's answer.)
     */
    int owed;
} conn;

/* Forget what a slot held WITHOUT freeing it: for the slot a live
 * connection has just been moved out of, whose buffers now belong to
 * wherever it moved to. Freeing here would free them out from under it. */
static void conn_clear(conn *c) {
    memset(c, 0, sizeof *c);
    c->fd = -1;
}

/* Release everything a slot owns and leave it empty. */
static void conn_reset(conn *c) {
    free(c->in);
    dbuf_free(&c->out);
    conn_clear(c);
}

static void conn_close(conn *c) {
    if (c->fd >= 0) close(c->fd);
    conn_reset(c);
}

/*
 * A connection ending, however it ended -- cleanly, torn, timed out, or
 * with the server shutting down. Its cursors go with it: the session
 * holds them, the transport is the only thing that knows the client is
 * gone, and a scan nobody can reach again is a scan holding a slot. So
 * does any write it was still waiting on: the entries stay committed
 * and still apply, but the answer has nowhere to go.
 */
static void conn_gone(dbi *inst, replica *rep, conn *c) {
    /* The session teardown reaches into cursors and streams, which the
     * writer thread may be applying beside: parked for it. */
    replica_pause_applies(rep);
    dbi_drop_client(inst, c->client);
    replica_resume_applies(rep);
    if (rep) replica_drop_client(rep, c->client);
    conn_close(c);
}

static int conn_reserve(conn *c, size_t need) {
    if (need <= c->in_cap) return 0;
    size_t nc = c->in_cap ? c->in_cap : 4096;
    while (nc < need) {
        if (nc > FRAME_MAX) return -1;
        nc *= 2;
    }
    uint8_t *nb = (uint8_t *)realloc(c->in, nc);
    if (!nb) return -1;
    c->in = nb;
    c->in_cap = nc;
    return 0;
}

static int set_nonblocking(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    if (fl < 0) return -1;
    return fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

/* Push out whatever is pending. 0 = made progress or nothing to do,
 * -1 = the connection is gone. Never blocks: the fd is non-blocking, and
 * what does not go now goes on the next POLLOUT. */
static int conn_flush(conn *c) {
    while (c->out_off < c->out.len) {
        ssize_t w = write(c->fd, c->out.data + c->out_off, c->out.len - c->out_off);
        if (w < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
            return -1;
        }
        c->out_off += (size_t)w;
    }
    c->out.len = 0;
    c->out_off = 0;
    if (c->out.cap > IDLE_BUFFER) dbuf_free(&c->out);
    c->quiet_since = now_ms();   /* answered: the silence starts again here */
    return 0;
}

/*
 * Read what has arrived, answer every whole request in it, and start the
 * response on its way. 0 = still here, -1 = closed or lost framing.
 *
 * A response is appended to `out` rather than written straight back
 * because the client may not be reading yet; the engine has already
 * finished with the request by then either way, so a slow reader delays
 * nobody but itself.
 */
/*
 * Every whole request already in the buffer, answered, and the answers
 * started on their way.
 *
 * Separate from the read because it is also what has to happen when a
 * DEFERRED answer finally arrives: the requests behind it were read long
 * ago -- a client is entitled to pipeline, and the two frames can share
 * one TCP segment -- and nothing would ever wake this connection again
 * if they were left sitting there. That was a hang, not a delay: the
 * client is waiting for the answer to a request the server is holding
 * and will not look at.
 */
static int conn_serve(dbi *inst, replica *rep, conn *c) {
    for (;;) {
        /* One deferred answer at a time, and nothing behind it: the next
         * request must not be answered before this one is. */
        if (c->owed) break;
        size_t total = 0;
        int m = frame_total(c->in, c->in_len, &total);
        if (m > 0) break;                             /* wait for more */
        if (m < 0) return -1;
        if (c->in_len < total) break;

        /* A replicated write is not answered here: it is planned,
         * proposed, and left for the log. Its response reaches this
         * connection through replica_ready, once the entries it became
         * have committed and applied. */
        int e = rep ? replica_submit(rep, c->client, c->in, total, &c->out)
                    : dbi_handle(inst, c->client, c->in, total, &c->out);
        if (e < 0) return -1;                         /* no response was built */
        if (e == 1) c->owed = 1;
        c->quiet_since = now_ms();                    /* it asked something */

        c->in_len -= total;
        memmove(c->in, c->in + total, c->in_len);
    }
    if (c->in_len == 0 && c->in_cap > IDLE_BUFFER) {
        free(c->in);
        c->in = NULL;
        c->in_cap = 0;
    }
    return conn_flush(c);
}

static int conn_readable(dbi *inst, replica *rep, conn *c) {
    uint8_t chunk[8192];
    ssize_t r = read(c->fd, chunk, sizeof chunk);
    if (r == 0) return -1;                            /* clean EOF */
    if (r < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) return 0;
        return -1;
    }
    if (conn_reserve(c, c->in_len + (size_t)r)) return -1;
    memcpy(c->in + c->in_len, chunk, (size_t)r);
    c->in_len += (size_t)r;
    return conn_serve(inst, rep, c);
}

/*
 * Tell a connection why it is being closed -- the table was full when it
 * arrived, or it went quiet -- in the shape every other refusal arrives
 * in (db_session.h owns it). Best effort by design: one non-blocking
 * write and then close, because a client that will not read its own
 * refusal must not become a reason to hold a slot.
 */
static void refuse_and_close(int fd, int code) {
    dbuf msg = {0};
    if (dbs_refusal(code, &msg) == BJ_OK && msg.data) {
        ssize_t ignored = write(fd, msg.data, msg.len);
        (void)ignored;
    }
    dbuf_free(&msg);
    close(fd);
}

static int listen_on(const char *host, int port) {
    struct in_addr a;
    if (inet_pton(AF_INET, host, &a) != 1) {
        fprintf(stderr, "--bind %s is not an IPv4 address\n", host);
        return -1;
    }

    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) { perror("socket"); return -1; }
    int one = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    addr.sin_addr = a;                  /* loopback unless --bind widened it */

    if (bind(srv, (struct sockaddr *)&addr, sizeof addr) != 0) { perror("bind"); close(srv); return -1; }
    if (listen(srv, 16) != 0) { perror("listen"); close(srv); return -1; }
    return srv;
}

/*
 * The server loop: poll the listener and every client, serve whichever
 * is ready, repeat. Returns only on a failure that ends the server --
 * one client's bad frame ends that client and nothing else.
 *
 * A client is polled for POLLOUT while it owes bytes and POLLIN
 * otherwise, which is also the backpressure: nothing new is read from a
 * client whose last answer has not gone out, so a pipelining client
 * cannot make the server hold an unbounded number of answers for it.
 */
/*
 * An install whose files are copied and ready (replica.h's orchestration
 * contract). The instance must be CLOSED across the swap -- its open
 * collections are positioned in the very files being replaced -- and
 * reopened on the other side; its lifetime is this file's, which is why
 * the orchestration is too. Every current database file is a victim:
 * the generation's own live map says what comes back.
 */
static int adopt_install(dbi **inst, replica *rep, dbi_root *rootops, int order,
                         root_state *rst) {
    dbuf dbs = {0}, victims = {0}, names = {0};
    int e = dbi_list(*inst, &dbs);
    if (!e) {
        cur c = { dbs.data, dbs.len, 0 };
        uint32_t ndb = 0;
        if (array_begin(&c, &ndb) == BJ_OK) {
            for (uint32_t i = 0; !e && i < ndb; i++) {
                const uint8_t *dn; uint32_t dlen;
                if (take_string(&c, &dn, &dlen)) break;
                names.len = 0;
                if (root_list_files(rst, (const char *)dn, dlen, &names)) continue;
                for (size_t at = 0; !e && at < names.len; ) {
                    size_t end = at;
                    while (end < names.len && names.data[end] != '\0') end++;
                    if (end > at) {
                        e = dbuf_put(&victims, dn, dlen);
                        if (!e) e = dbuf_put(&victims, (const uint8_t *)"/", 1);
                        if (!e) e = dbuf_put(&victims, names.data + at, end - at);
                        if (!e) e = dbuf_put(&victims, (const uint8_t *)"", 1);
                    }
                    at = end + 1;
                }
            }
        }
    }

    dbi_close(*inst);
    *inst = NULL;
    if (!e) e = replica_adopt_finish(rep, (const char *)victims.data, victims.len);
    if (!e) e = dbi_open(rootops, order, inst);
    if (!e) replica_set_instance(rep, *inst);

    /* A directory the snapshot restored nothing into is a database the
     * cluster does not have: remove it, or it lingers as a name with no
     * catalog behind it. */
    if (!e) {
        cur c = { dbs.data, dbs.len, 0 };
        uint32_t ndb = 0;
        if (array_begin(&c, &ndb) == BJ_OK) {
            for (uint32_t i = 0; i < ndb; i++) {
                const uint8_t *dn; uint32_t dlen;
                if (take_string(&c, &dn, &dlen)) break;
                names.len = 0;
                if (root_list_files(rst, (const char *)dn, dlen, &names) == BJ_OK &&
                    names.len == 0) {
                    int removed = 0;
                    rootops->remove(rootops->ctx, (const char *)dn, dlen, &removed);
                }
            }
        }
    }
    dbuf_free(&dbs);
    dbuf_free(&victims);
    dbuf_free(&names);
    return e;
}

/*
 * Hand every answer the replica has finished to the connection waiting for
 * it. Drops a connection that has died on the way out, compacting `*np`.
 *
 * `serve` says whether to go on and run whatever that client PIPELINED
 * behind the answer, and it is a parameter rather than always-on because of
 * one caller. Before an install adopts, the answers already built have to
 * go out -- they were read from files that are about to be replaced -- but
 * running a new request there would submit work against an instance that is
 * one line from being closed, and the reader drain has already gone past.
 * So that caller delivers with `serve` off and serves afterwards, when the
 * new instance is the one a request would run against.
 */
static int deliver_ready(dbi *inst, replica *rep, conn *cs, int *np, int serve) {
    for (;;) {
        uint64_t owner = 0;
        int have = 0;
        dbuf answer = {0};
        if (replica_ready(rep, &owner, &answer, &have) != 0) { dbuf_free(&answer); return -1; }
        if (!have) { dbuf_free(&answer); return 0; }
        int found = -1;
        for (int i = 0; i < *np; i++) if (cs[i].client == owner) { found = i; break; }
        /* Nobody to give it to: the connection went while its write was in
         * the log. The entries still committed and still applied -- that is
         * what committed means. */
        if (found >= 0) {
            cs[found].owed = 0;      /* it can be asked things again */
            /* Its silence starts NOW. It has been waiting on us, possibly
             * for longer than the idle timeout, and the timer must not take
             * its slot back the instant it is free to speak again. */
            cs[found].quiet_since = now_ms();
            int dead = dbuf_put(&cs[found].out, answer.data, answer.len) != 0;
            if (!dead && serve) dead = conn_serve(inst, rep, &cs[found]) != 0;
            if (dead) {
                conn_gone(inst, rep, &cs[found]);
                cs[found] = cs[*np - 1];
                conn_clear(&cs[*np - 1]);
                (*np)--;
            }
        }
        dbuf_free(&answer);
    }
}

static int serve_forever(dbi **inst_p, replica *rep, peers *px, int srv,
                         int max_clients, int idle_seconds,
                         dbi_root *rootops, int order, root_state *rst) {
    dbi *inst = *inst_p;
    const uint64_t idle_ms = (uint64_t)(idle_seconds > 0 ? idle_seconds : 0) * 1000u;
    conn *cs = (conn *)calloc((size_t)max_clients, sizeof *cs);
    /* Clients, the listener, and whatever the peer transport asks to
     * have watched -- its own listener and one socket per direction per
     * member (server/peers.h bounds it, which is what makes this one
     * allocation rather than a growing array). */
    /* ...plus one each for the reader pool's and the writer's wake pipes
     * (server/readers.h, server/writer.h), which are how work finished on
     * another thread interrupts a poll() that is otherwise blocked with
     * no timeout at all. */
    struct pollfd *pf = (struct pollfd *)calloc((size_t)max_clients + 1 + PEERS_MAX_FDS + 2,
                                                sizeof *pf);
    if (!cs || !pf) { free(cs); free(pf); return -1; }
    for (int i = 0; i < max_clients; i++) cs[i].fd = -1;
    int n = 0;              /* live connections, kept packed at the front of cs */
    /* The idle timer's honesty, in two numbers: `listened_at` is when this
     * pass stopped being able to hear anyone, and `unheard_tail` is how long
     * the previous pass went on working after that. See the forgiveness
     * before the sweep. */
    uint64_t listened_at = now_ms();
    uint64_t unheard_tail = 0;
    /* 1 is --stdio's, so a client id means the same thing in both
     * transports and neither can be mistaken for "no client". */
    uint64_t clients = 1;

    for (;;) {
        pf[0].fd = srv;
        pf[0].events = POLLIN;
        pf[0].revents = 0;
        for (int i = 0; i < n; i++) {
            pf[i + 1].fd = cs[i].fd;
            /* Neither, while a deferred answer is outstanding: the bytes
             * stay in the kernel's buffer, which is where backpressure
             * belongs. POLLHUP and POLLERR arrive whatever is asked for,
             * so a client that hangs up meanwhile is still noticed. */
            pf[i + 1].events = (cs[i].out.len > cs[i].out_off) ? POLLOUT
                             : (cs[i].owed ? 0 : POLLIN);
            pf[i + 1].revents = 0;
        }
        /* The peers, after the clients: their indices are the
         * transport's own and stay meaningful for exactly this pass. */
        const int pbase = n + 1;
        const uint32_t pn = px ? peers_watch(px) : 0;
        for (uint32_t i = 0; i < pn; i++) {
            int want_write = 0;
            pf[pbase + i].fd = peers_fd_at(px, i, &want_write);
            /* Both directions, always. A client is polled for one at a
             * time on purpose -- that is the backpressure -- but a peer
             * pair is symmetric, and two members that each stopped
             * reading while they owed bytes would wedge each other. What
             * bounds a peer's traffic is the node: one request in flight
             * per peer, and no more until it is answered. */
            pf[pbase + i].events = (short)(POLLIN | (want_write ? POLLOUT : 0));
            pf[pbase + i].revents = 0;
        }
        /*
         * The reader pool's wake pipe, last. Its slot moves with the
         * connection count like the peers' do, and -1 is a slot poll()
         * ignores -- so a server with no reader threads watches exactly
         * what it watched before.
         */
        const int wbase = pbase + (int)pn;
        const int wake_fd = replica_read_wake_fd(rep);
        pf[wbase].fd = wake_fd;
        pf[wbase].events = POLLIN;
        pf[wbase].revents = 0;
        /* The writer's wake, one slot on: a committed entry finishing its
         * apply is deliverable work exactly as a finished read is. */
        const int wwbase = wbase + (wake_fd >= 0 ? 1 : 0);
        const int wwake_fd = replica_write_wake_fd(rep);
        pf[wwbase].fd = wwake_fd;
        pf[wwbase].events = POLLIN;
        pf[wwbase].revents = 0;

        /* Sleep until something happens or the earliest deadline, rather
         * than waking on a tick to find nothing to do. No timer, no
         * timeout: poll blocks until a socket is ready. */
        int wait_ms = -1;
        /*
         * Except when somebody is owed a change event. Everything else
         * here becomes deliverable because a socket did something, which
         * is what poll waits for; an event becomes deliverable because
         * ANOTHER client wrote, and the connection it is owed to may be
         * silent, backed up, or both. Sleeping on that is how an
         * overflow notice sits undelivered until an unrelated request
         * happens to wake the loop.
         */
        if (rep ? replica_streams_pending(rep) : dbi_stream_pending(inst))
            wait_ms = 0;
        else if (idle_ms && n > 0) {
            uint64_t now = now_ms(), earliest = 0;
            for (int i = 0; i < n; i++)
                if (i == 0 || cs[i].quiet_since < earliest) earliest = cs[i].quiet_since;
            uint64_t due = earliest + idle_ms;
            wait_ms = due <= now ? 0 : (int)(due - now);
        }
        /*
         * And the Raft timers, which are the second thing here that
         * happens because time passed rather than because a socket did.
         * An election that never fires because nothing connected is a
         * cluster that never elects; whichever deadline is nearer wins.
         */
        if (rep) {
            int tick = replica_wait_ms(rep, now_ms());
            if (wait_ms < 0 || tick < wait_ms) wait_ms = tick;
        }

        int r = poll(pf, (nfds_t)(n + 1 + (int)pn + (wake_fd >= 0 ? 1 : 0)
                                  + (wwake_fd >= 0 ? 1 : 0)), wait_ms);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        /* When this pass began WORKING, which is what the forgiveness at the
         * bottom of the loop is measured from. Not when it began waiting:
         * poll is where a client is heard, so time spent there is not time
         * it went unheard in. */
        const uint64_t pass_began = now_ms();

        /*
         * The peers, before the clock: bytes that have arrived are what
         * the node's next tick has to reason about, and a vote or an
         * append left sitting in a socket buffer for one more pass is an
         * election timeout's worth of latency on every message.
         */
        /* The transport's own clock first: it is what a request in
         * flight is timed against, and what a connection dropped during
         * this pass dates its next dial from. */
        if (px) peers_pump(px, now_ms());
        for (uint32_t i = 0; i < pn; i++) {
            short ev = pf[pbase + i].revents;
            if (!ev) continue;
            peers_ready(px, i, (ev & (POLLIN | POLLHUP)) != 0,
                        (ev & POLLOUT) != 0, (ev & (POLLERR | POLLNVAL)) != 0);
        }

        /* The clock, before anything reads a role or a commit index off
         * the node: an election that is due is due whether or not a
         * socket woke us. */
        if (rep) {
            int te = replica_tick(rep, now_ms());
            if (te != 0) {
                /* What halted it, not merely that it did: every reason
                 * is a different operator problem, and a replica that
                 * stops without saying which has told nobody anything. */
                fprintf(stderr, "replica: halted (%d: %s)\n", te, dc_strerror(te));
                break;
            }
            /* An install that has committed: the log moves to it now, and
             * its files are copied while this loop goes on. */
            if (replica_adopt_pending(rep)) {
                int be = replica_drain_applies(rep);
                if (!be) be = replica_adopt_begin(rep);
                if (be != 0) {
                    fprintf(stderr, "replica: an install could not begin (%d: %s)\n",
                            be, dc_strerror(be));
                    break;
                }
            }
            /*
             * And one whose copies are made, and are waiting to take the
             * live files' names. Between this line and its return every open cursor
             * and stream dies with the instance -- the state they were
             * positioned in is the one being replaced, and a member that
             * receives installs is a follower nobody could open one on
             * anyway.
             */
            if (replica_adopt_ready(rep)) {
                /* THE WRITER FIRST: everything already handed to it is
                 * applied and its results delivered into the requests
                 * waiting for them, before the instance those applies run
                 * against is closed. It stays idle from here to the swap
                 * -- nothing below pumps -- which is what makes closing
                 * the instance under it safe. */
                int wde = replica_drain_applies(rep);
                if (wde != 0) {
                    fprintf(stderr, "replica: the writer would not finish before"
                                    " an install (%d: %s)\n", wde, dc_strerror(wde));
                    break;
                }
                /* Adoption closes the whole instance and puts different
                 * files where the database looks. Every read view any
                 * worker holds points into the files being replaced, so
                 * they have to be finished with before this runs -- the
                 * same rule as a dropped collection, at the largest scale
                 * it comes in. */
                int rde = replica_wait_reads_idle(rep, REPLICA_DRAIN_INSTALL);
                if (rde != 0) {
                    fprintf(stderr, "replica: readers would not finish before an"
                                    " install (%d: %s)\n", rde, dc_strerror(rde));
                    break;
                }
                /*
                 * AND HAND THEM OVER, before the files they were read from
                 * stop existing. The drain reaps a finished read into the
                 * request that is waiting for it; delivery is a later step
                 * of the same pass, and adoption happens in between --
                 * `replica_adopt_finish` releases every pending, because whatever
                 * is waiting there is waiting on an instance that is gone.
                 *
                 * That was true when it was written. Once a FOLLOWER began
                 * offloading its stale reads it stopped being true: the
                 * answer released is a finished, correct, already-paid-for
                 * stale read, and the client it belonged to was left owed
                 * an answer that no longer existed anywhere -- exempt from
                 * the idle sweep because it was owed, so it waited forever.
                 * test/soak-install.js hangs within ninety seconds without
                 * this, on a cluster whose three members are all healthy.
                 *
                 * Not `serve`: a request pipelined behind the answer must
                 * not run here. It would submit work against an instance one
                 * line from being closed, and the drain is already past.
                 */
                if (deliver_ready(inst, rep, cs, &n, /*serve*/0) != 0) {
                    fprintf(stderr, "replica: an answer could not be delivered"
                                    " before an install\n");
                    break;
                }
                int ae = adopt_install(&inst, rep, rootops, order, rst);
                *inst_p = inst;
                if (ae != 0) {
                    fprintf(stderr, "replica: snapshot adoption failed (%d: %s)\n",
                            ae, dc_strerror(ae));
                    break;
                }
                /*
                 * NOW the pipelined requests, against the instance that
                 * exists. A connection whose answer just went out has
                 * `owed` clear and may have its next request sitting in its
                 * input buffer already -- no more bytes are coming, so no
                 * POLLIN will arrive to prompt it, and without this it waits
                 * on a server that is not going to ask.
                 */
                for (int i = n - 1; i >= 0; i--) {
                    if (cs[i].owed) continue;
                    if (conn_serve(inst, rep, &cs[i]) == 0) continue;
                    conn_gone(inst, rep, &cs[i]);
                    cs[i] = cs[n - 1];
                    conn_clear(&cs[n - 1]);
                    n--;
                }
            }
        }

        /*
         * TIME NOBODY COULD HAVE BEEN HEARD IN IS NOT SILENCE ANYBODY CHOSE,
         * and the idle timer must not charge it to them.
         *
         * This loop is one thread. While it is inside a single long piece of
         * work -- a local snapshot streaming every database into a
         * generation, a compact, an index backfill, a reader drain, or
         * simply a machine so oversubscribed that a pass takes seconds -- it
         * reads from no socket at all. Every connection then looks silent
         * for exactly as long as that took, and the sweep below reaps the
         * ones that are not owed an answer. The client did nothing wrong:
         * its next request may already be sitting in its socket buffer,
         * unread, and it is closed with -45 before the loop looks at it.
         * `owed` protects a client waiting on an answer; it does not protect
         * one whose next request has not been read yet.
         *
         * Reproduced with --idle-timeout 1 against a 250,000-document
         * collection, where a member's own snapshot outlasts the timeout and
         * disconnects a client that has been inserting without pause. At the
         * default sixty seconds it takes a badly loaded machine, which is
         * where it was first seen: two sanitized soaks and a twelve-way
         * compile on twelve cores, dropping four healthy connections at
         * once, twice, and never again on a quiet one.
         *
         * So the work is measured and forgiven, BEFORE the sweep it would
         * otherwise decide. Nothing is forgiven for time spent in poll(),
         * which is where a client is heard. The clamp is not decoration: a
         * quiet_since pushed past `now` would underflow the unsigned
         * comparison below and reap instantly.
         */
        /* Whatever has gone quiet, before anything else: a slot held by a
         * client that is not there any more is the one this exists for. */
        if (idle_ms) {
            /*
             * ONE `now` for the forgiveness AND the comparison, which is not
             * tidiness -- it is the whole safety of this block.
             *
             * The first version of this took its own clock reading, clamped
             * every connection's quiet_since to THAT, and left the sweep
             * below to compare against a second reading. Two readings can
             * disagree, and when they did, every quiet_since sat a hundred
             * milliseconds in the future of the one that mattered:
             * `now - quiet_since` is UNSIGNED, so a future stamp is not a
             * small negative but 2^64, every connection is instantly past
             * every timeout, and the server drops all of them in one pass.
             * A soak caught it doing exactly that -- fifteen healthy clients
             * at once, "quiet 18446744073709551508ms" -- which is a far worse
             * failure than the rare stray -45 the forgiveness was added to
             * prevent.
             *
             * With one reading, `now >= pass_began` holds by construction
             * (same pass, monotonic clock) so the subtraction cannot
             * underflow, and the clamp is against the very value the
             * comparison uses. The guard inside the loop then makes any
             * future stamp from ANY other source harmless rather than fatal.
             */
            uint64_t now = now_ms();
            const uint64_t unheard = unheard_tail + (now - pass_began);
            unheard_tail = 0;
            if (unheard > PASS_FORGIVE_MS) {
                for (int i = 0; i < n; i++) {
                    cs[i].quiet_since += unheard;
                    if (cs[i].quiet_since > now) cs[i].quiet_since = now;
                }
            }
            /* From here to the bottom of the pass is the tail the next one
             * forgives; the sweep and the request loop are both inside it. */
            listened_at = now;

            for (int i = n - 1; i >= 0; i--) {
                /*
                 * NOT A CONNECTION THAT IS WAITING ON US. `owed` means its
                 * answer is being worked on -- a write in the log, or a long
                 * read on a reader thread -- and the pollset stops asking it
                 * for POLLIN meanwhile, so `quiet_since` cannot advance
                 * however busy the client is being on our behalf. The timer
                 * exists to take back a slot held by a client that is not
                 * there; a client owed an answer is the opposite of that.
                 *
                 * A socket that has actually gone is still noticed:
                 * POLLHUP and POLLERR arrive whatever is asked for.
                 */
                if (cs[i].owed) continue;
                /*
                 * NOR ONE THAT HAS ALREADY SPOKEN. This sweep runs BEFORE
                 * the request loop, so a connection whose POLLIN is set has
                 * a request sitting in the pollset that this same pass is
                 * about to serve. Reaping it here answers "it asked nothing"
                 * to a client whose question we are holding.
                 *
                 * It is a narrow race -- the request has to arrive in the
                 * same pass the timeout expires in -- and narrow is exactly
                 * why it is worth closing by construction rather than
                 * waiting to see it again.
                 */
                if (pf[i + 1].revents & POLLIN) {
                    cs[i].quiet_since = now;
                    continue;
                }
                /*
                 * A STAMP THAT IS NOT IN THE PAST IS NOT EVIDENCE OF
                 * ANYTHING, and must never be evidence of everything. The
                 * subtraction below is unsigned, so `quiet_since` one
                 * millisecond ahead of `now` reads as 2^64 milliseconds of
                 * silence and takes the slot instantly -- and since the
                 * clock is shared, whatever put one connection ahead has
                 * probably put them all ahead, which is a server that drops
                 * every client at once. Pulled back to now and left alone:
                 * the next pass judges it against a clock it can trust.
                 */
                if (cs[i].quiet_since > now) {
                    /*
                     * Defence in depth, and a canary. `now_ms` no longer
                     * hands out a reading below the previous one, so nothing
                     * should reach here -- but the cost of being wrong about
                     * that is every client at once, and the cost of this is a
                     * comparison. If it ever prints, the clock did something
                     * the accessor did not catch, and that is worth knowing
                     * rather than absorbing silently.
                     */
                    static int said_future = 0;
                    if (!said_future) {
                        said_future = 1;
                        fprintf(stderr, "nisaba: client %llu was last heard"
                                        " %llums in the FUTURE; the idle timer"
                                        " is ignoring it\n",
                                (unsigned long long)cs[i].client,
                                (unsigned long long)(cs[i].quiet_since - now));
                        fflush(stderr);
                    }
                    cs[i].quiet_since = now;
                    continue;
                }
                if (now - cs[i].quiet_since < idle_ms) continue;
                /*
                 * SAID, not done in silence. Taking a slot back closes a
                 * client's connection, and "it asked nothing" is a claim
                 * about the client that the server is not always right
                 * about -- a pass that ran long, a request already sitting
                 * unread in its buffer. The state that decided it is one
                 * line, printed once per reap, which is rare by
                 * construction; without it the only evidence is a -45 on a
                 * client that believes it was talking.
                 */
                fprintf(stderr, "nisaba: took back slot %d (client %llu):"
                                " quiet %llums, %zu byte(s) unread, %zu unsent,"
                                " revents 0x%x\n",
                        i, (unsigned long long)cs[i].client,
                        (unsigned long long)(now - cs[i].quiet_since),
                        cs[i].in_len, cs[i].out.len - cs[i].out_off,
                        (unsigned)pf[i + 1].revents);
                fflush(stderr);
                int fd = cs[i].fd;
                cs[i].fd = -1;              /* conn_gone must not close it first */
                conn_gone(inst, rep, &cs[i]);
                refuse_and_close(fd, DC_ERR_IDLE_TIMEOUT);
                cs[i] = cs[n - 1];
                conn_clear(&cs[n - 1]);
                n--;
                pf[i + 1].revents = 0;      /* its slot now holds a different client */
            }
        }

        /* Clients first, so a burst of connections cannot starve the
         * clients already being served. Backwards, because dropping one
         * moves the last into its slot. */
        for (int i = n - 1; i >= 0; i--) {
            short ev = pf[i + 1].revents;
            if (!ev) continue;
            int dead = 0;
            if (ev & (POLLERR | POLLNVAL)) dead = 1;
            else if (ev & POLLOUT) dead = conn_flush(&cs[i]) != 0;
            else if (ev & (POLLIN | POLLHUP)) dead = conn_readable(inst, rep, &cs[i]) != 0;
            if (dead) {
                conn_gone(inst, rep, &cs[i]);
                cs[i] = cs[n - 1];      /* the last one moves into the hole */
                conn_clear(&cs[n - 1]); /* and its old slot owns nothing now */
                n--;
            }
        }

        /*
         * Frames nobody asked for: the change events other clients'
         * writes produced this pass. Appended to whatever each
         * connection already owes, so the ordinary flush carries them
         * out -- the transport still writes bytes it has not read.
         *
         * After the request loop, so an event caused by a write reaches
         * every watcher on the same pass that performed it. A connection
         * whose buffer is already growing is one whose peer has stopped
         * reading; the session's per-stream bound is what stops that
         * becoming this process's problem, and it says so (-60, on the
         * stream, when it overflows).
         */
        /* Only when the hint says there could be events: the drain has
         * to pause the writer, and a pause taken every pass to find
         * nothing was the single biggest read-latency tax a write burst
         * paid (replica.h's gate says the numbers). */
        if (rep ? replica_streams_pending(rep) : dbi_stream_pending(inst)) {
        replica_pause_applies(rep);
        for (int i = n - 1; i >= 0; i--) {
            int any = 0;
            /* Not while an answer is deferred. Events would jump the
             * held answer -- and for a watch that answer is the one
             * carrying the stream id, so the client would be handed
             * events for a stream it has not been told exists and drop
             * them. The queue is the session's, bounded and counted;
             * everything flows the moment the answer does. */
            if (cs[i].owed) continue;
            for (;;) {
                /* Stop filling a connection that is not draining. This
                 * is what makes the SESSION's per-stream bound the real
                 * one: without it the backlog would simply move here
                 * instead, into a buffer nothing counts, and a consumer
                 * that stopped reading would cost this process memory
                 * rather than costing itself its stream. */
                if (cs[i].out.len - cs[i].out_off >= OUT_HIGH_WATER) break;
                int have = 0;
                if (dbi_stream_take(inst, cs[i].client, &cs[i].out, &have) != 0) break;
                if (!have) break;
                any = 1;
            }
            /* Written now rather than left for the next POLLOUT: poll
             * sleeps until a socket is ready or a connection goes idle,
             * and an event nobody is waiting on would sit there for the
             * whole idle timeout. Backwards, and reaping the same way,
             * because a failed write is a connection that has gone. */
            if (!any) continue;
            if (conn_flush(&cs[i]) != 0) {
                conn_gone(inst, rep, &cs[i]);
                cs[i] = cs[n - 1];
                conn_clear(&cs[n - 1]);
                n--;
            }
        }
        if (rep) replica_streams_note(rep);
        replica_resume_applies(rep);
        }

        /*
         * Answers to writes that have now committed and applied. They
         * are appended to whatever their connection already owes, so the
         * ordinary flush carries them out -- the same path a change
         * event takes, for the same reason: the transport still writes
         * bytes nobody has just read.
         */
        if (rep) {
            /*
             * Reads that finished on a reader thread, moved into the
             * requests waiting for them -- so the loop below delivers them
             * by exactly the path a write's answer takes.
             *
             * Not gated on the pipe's POLLIN. A completion queued between
             * the drain and here has spent its wake byte already, and one
             * whose byte arrives after this pass wakes the next one; asking
             * the queue unconditionally costs a mutex and cannot miss.
             */
            int re = replica_reap_reads(rep);
            if (re != 0) {
                fprintf(stderr, "replica: a finished read could not be delivered"
                                " (%d: %s)\n", re, dc_strerror(re));
                break;
            }
            /* ...and then whatever each client pipelined behind its answer
             * and has been waiting for exactly this. */
            (void)deliver_ready(inst, rep, cs, &n, /*serve*/1);
        }

        if (pf[0].revents & POLLIN) {
            int c = accept(srv, NULL, NULL);
            if (c < 0) {
                if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) perror("accept");
            } else if (n >= max_clients) {
                refuse_and_close(c, DC_ERR_TOO_MANY_CLIENTS);
            } else if (set_nonblocking(c) != 0) {
                close(c);
            } else {
                conn_reset(&cs[n]);
                cs[n].fd = c;
                cs[n].client = ++clients;   /* ids are never reused */
                cs[n].quiet_since = now_ms();
                n++;
            }
        }

        /* The part of this pass that came AFTER the forgiveness above -- a
         * client's own long compact, an index backfill, a reader drain -- is
         * time nobody could be heard in either. Carried, because the sweep
         * it has to be forgiven before is the next pass's. Only when the
         * timer is on: with it off `listened_at` is never refreshed and this
         * would grow without bound for nothing to read. */
        if (idle_ms) unheard_tail = now_ms() - listened_at;
    }

    for (int i = 0; i < n; i++) conn_gone(inst, rep, &cs[i]);
    free(cs);
    free(pf);
    return -1;
}
#endif

static void usage(const char *me) {
    fprintf(stderr,
            "usage: %s [--stdio] [--port N] [--bind HOST] [--order N]\n"
            "           [--max-clients N] [--idle-timeout SECONDS] [--raft NODE_ID]\n"
            "           [--raft-port N] [--raft-bind HOST] [--raft-advertise HOST]\n"
            "           [--peer ID@HOST:PORT ...]\n"
            "           [--join HOST:PORT ...] [--leave NODE_ID]\n"
            "           [--snapshot-entries N] [--group N]\n"
            "           [--election-timeout MIN[:MAX]] [--heartbeat MS]\n"
            "           [--max-batch BYTES] [--index-chunk DOCS]\n"
            "           [--read-threads N|auto] [--read-offload-min DOCS]\n"
            "           [--write-thread 0|1]\n"
            "  serves the instance in the preopened directory \".\"\n"
            "  --bind: where the client wire listens (default 127.0.0.1;\n"
            "         widen it consciously -- there is no auth on this wire)\n"
            "  --raft replicates every write through a log before applying it\n"
            "  --group: which cluster this member belongs to. Every member of one\n"
            "         cluster is given the same number and different clusters get\n"
            "         different ones; a member refuses to start if a peer reports\n"
            "         another, or if this directory was written by another. It is\n"
            "         given rather than derived because a member cannot work it out\n"
            "         and agree with the others about it (server/group.h)\n"
            "  --snapshot-entries: applied entries between local snapshots, which\n"
            "         bound the log (default 8192; 0 never compacts)\n"
            "  --raft-port is where the other members reach this one\n"
            "  --raft-bind: where the peer wire listens (default 127.0.0.1)\n"
            "  --raft-advertise: the address the OTHERS dial -- the one a\n"
            "         bootstrap or join writes into the log; required when\n"
            "         --raft-bind is 0.0.0.0\n"
            "  --peer names a member and where to reach IT; repeat per member\n"
            "  --join asks a RUNNING cluster to admit this node, knowing only a\n"
            "         seed address; repeat for more seeds. Use INSTEAD of --peer\n"
            "  --leave asks that cluster to remove NODE_ID, then exits without\n"
            "         serving; it needs --join to say who to ask\n"
            "  --election-timeout: how long without hearing from the leader\n"
            "         before standing against it, in ms, drawn at random from\n"
            "         [MIN,MAX) per election (default 150:300; MAX defaults to\n"
            "         twice MIN). Widen it for a slow or contended network --\n"
            "         and give EVERY member of the cluster the same value\n"
            "  --heartbeat: the leader's idle interval in ms (default 50); it\n"
            "         must be well under --election-timeout's minimum, or the\n"
            "         others depose a leader that is working\n"
            "  --index-chunk: documents one staged index-build entry advances\n"
            "           (default 64 -- one updateMany wave's worth of apply).\n"
            "           Smaller = shorter applies; larger = a faster build.\n"
            "           Applies to builds this member proposes.\n"
            "  --max-batch: the replication window in bytes (default 65536).\n"
            "         One AppendEntries is in flight per follower, so catch-up\n"
            "         throughput is window/RTT: widen it for members a WAN\n"
            "         separates\n"
            "  --read-threads: how many threads answer LONG reads, so that one\n"
            "         client's scan stops delaying everybody else's. DEFAULT\n"
            "         `auto`: min(4, the cpus this machine can spare), for any\n"
            "         replicated server. 0 turns it off -- every read on the\n"
            "         serving thread, byte for byte as it was before this\n"
            "         existed. Lowered to the cpus this machine can spare, and reported\n"
            "         by `ping` as readThreads with the routing it did as\n"
            "         longReads / shortReads / movedReads. More than one also\n"
            "         scales SCAN throughput, to about the core count: on six\n"
            "         cores, 4.4x with eight workers\n"
            "  --read-offload-min: how many documents a collection must hold\n"
            "         before a scanning read of it is worth moving (default\n"
            "         %d). Below it a read is cheaper answered inline than\n"
            "         queued\n"
            "  --write-thread: whether committed entries are applied on a\n"
            "         writer thread (default 1 on a replicated server; wasm\n"
            "         has none). 0 applies inline on the serving thread,\n"
            "         byte for byte as it always did\n", me, REPLICA_READ_MIN_DOCS);
}

/*
 * `ID@HOST:PORT`. One member and where to reach it -- the BOOTSTRAP set,
 * for a cluster that has no log yet. Every member has to be given the
 * same one, because a member missing from one node's list is a vote that
 * node will never count; after the first CONFIG entry the log is the
 * member set and this stops being consulted. `--join` is the other way
 * in, and the two are refused together.
 */
static int parse_peer(const char *spec, uint64_t *id, char *host, size_t host_cap,
                      int *port) {
    const char *at = strchr(spec, '@');
    if (!at || at == spec) return -1;
    char *end = NULL;
    long long n = strtoll(spec, &end, 10);
    if (end != at || n <= 0) return -1;
    const char *colon = strrchr(at + 1, ':');
    if (!colon || colon == at + 1) return -1;
    size_t hlen = (size_t)(colon - (at + 1));
    if (hlen >= host_cap) return -1;
    memcpy(host, at + 1, hlen);
    host[hlen] = '\0';
    int p = atoi(colon + 1);
    if (p <= 0 || p > 65535) return -1;
    *id = (uint64_t)n;
    *port = p;
    return 0;
}

/*
 * `HOST:PORT`. A seed, which is an address and NOT an id -- a joiner
 * does not know the ids of the cluster it is asking to be let into, and
 * would have no way to check one if it were given.
 *
 * It has to be a DIRECT address. A load balancer in front of a member
 * breaks node identity: the answer to a join comes from the node that
 * parked it, and a redirect names a member rather than a service.
 */
static int parse_seed(const char *spec, seed_addr *out) {
    const char *colon = strrchr(spec, ':');
    if (!colon || colon == spec) return -1;
    size_t hlen = (size_t)(colon - spec);
    if (hlen >= sizeof out->host) return -1;
    memcpy(out->host, spec, hlen);
    out->host[hlen] = '\0';
    int p = atoi(colon + 1);
    if (p <= 0 || p > 65535) return -1;
    out->port = p;
    return 0;
}

/*
 * `MIN` or `MIN:MAX`, in milliseconds. One number is the common case --
 * "give it longer" -- and the maximum follows it, because the SPREAD is
 * what stops two followers campaigning in step and a caller who widened
 * only the floor would have narrowed it to nothing.
 */
static int parse_election(const char *spec, int64_t *min_ms, int64_t *max_ms) {
    char *end = NULL;
    long long lo = strtoll(spec, &end, 10);
    if (end == spec || lo <= 0) return -1;
    long long hi = lo * 2;
    if (*end == ':') {
        const char *rest = end + 1;
        hi = strtoll(rest, &end, 10);
        if (end == rest || hi <= 0) return -1;
    }
    if (*end != '\0') return -1;
    if (hi < lo) return -1;
    *min_ms = (int64_t)lo;
    *max_ms = (int64_t)hi;
    return 0;
}

/* A snapshot holds every database file open while it copies them, and the
 * usual soft limit -- 256 on macOS, 1024 on Linux -- is fewer than a
 * snapshot may have. Best effort: short of it, that snapshot fails and says so. */
static void raise_file_limit(void) {
#ifndef __wasi__
    struct rlimit rl;
    const rlim_t want = 10240;
    if (getrlimit(RLIMIT_NOFILE, &rl) || rl.rlim_cur >= want) return;
    rl.rlim_cur = rl.rlim_max == RLIM_INFINITY || rl.rlim_max > want ? want : rl.rlim_max;
    (void)setrlimit(RLIMIT_NOFILE, &rl);
#endif
}

int main(int argc, char **argv) {
    raise_file_limit();
    int use_stdio = 0;
    int port = DEFAULT_PORT;
    int max_clients = MAX_CLIENTS;
    int idle_seconds = DEFAULT_IDLE_TIMEOUT;
    /*
     * The B+ tree order for files this process CREATES -- a fresh
     * database in an empty directory, and any collection or index made
     * later in its life.
     *
     * NOT something a reader has to be told. A tree records its own
     * order in its metadata and bpt_open reads it back, so this reaches
     * bpt_create and rtree_create (db_session.c) and nothing else, and
     * an existing database opens correctly whatever is passed here.
     */
    int order = DC_DEFAULT_ORDER;
    /*
     * Applied entries between snapshots, replica.h's compaction trigger.
     * Non-zero BY DEFAULT, because "the log grows without bound" was a
     * standing debt, not a behavior anybody chose -- a member that never
     * compacts is now something an operator asks for (0), not something
     * that happens to everyone who did not know to ask. The figure is a
     * policy knob, not a correctness one: smaller means more frequent
     * pauses and a shorter change-stream resume horizon, larger means a
     * longer log to replay at startup.
     */
    long snapshot_entries = 8192;
    /* Which cluster this member belongs to (server/group.h). Given by
     * whoever places the cluster, because it is the only party that knows
     * -- a member cannot derive it and agree with the others about it. */
    long long group = 0;
    /* 0 = not a replica: every write is applied where it lands, which is
     * what this server has always done and what it still does by
     * default. A node id turns the log on. */
    int node_id = 0;
    /* Where the other members reach this one, and who they are. Both
     * empty is a group of one: a replica with nobody to count but
     * itself, which is what --raft alone has always meant. */
    int raft_port = 0;
    /*
     * Where each wire LISTENS: loopback unless consciously widened,
     * the same default the HTTP front's --listen keeps. --raft-advertise
     * is the third fact binding cannot answer: the address of RECORD --
     * what a bootstrap or a join writes into the log for the others to
     * dial forever after -- which a wildcard bind cannot be.
     */
    const char *bind_host = "127.0.0.1";
    const char *raft_bind = "127.0.0.1";
    const char *raft_advertise = NULL;
    const char *peer_spec[PEERS_MAX];
    int n_peers = 0;
    /* Seeds: addresses of members already running, for a node that wants
     * IN and has no member list of its own. --leave uses the same seeds
     * to say who to ask. */
    seed_addr seeds[JOIN_MAX_SEEDS];
    int n_seeds = 0;
    uint64_t leave_id = 0;
    /* All zero is replica.h's default clock. */
    replica_timing timing = {0};
    /* 0 is the engine's default window (64 KB). */
    long max_batch = 0;
    long index_chunk = 0;
    /* -1 means "not given", so an explicit --read-threads 0 is
     * distinguishable from silence -- it is not, in effect, but a flag
     * whose absence and whose zero are the same value is one that cannot
     * later grow a different default without breaking somebody. */
    long read_threads = -1;
    /* Whether the number came from the machine rather than from argv, so
     * the announcement can say which -- threads appearing after an upgrade
     * should be explicable from the log alone. Always zero on a build with
     * no threads, where the announcement it feeds cannot be reached. */
    int auto_threads = 0;
    long read_min_docs = -1;
    /* -1 means "not given": the default is ON for a replicated server on
     * a build with threads, and --write-thread 0 is the reversibility
     * lever -- applies inline on the serving thread, byte for byte as
     * they always ran, proven equivalent by the oracle rather than
     * asserted. */
    long write_thread = -1;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--stdio") == 0) use_stdio = 1;
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = atoi(argv[++i]);
        else if (strcmp(argv[i], "--order") == 0 && i + 1 < argc) {
            order = atoi(argv[++i]);
            if (order < 3) { fprintf(stderr, "--order must be at least 3\n"); return 2; }
        }
        else if (strcmp(argv[i], "--idle-timeout") == 0 && i + 1 < argc) {
            idle_seconds = atoi(argv[++i]);
            if (idle_seconds < 0) { fprintf(stderr, "--idle-timeout cannot be negative\n"); return 2; }
        }
        else if (strcmp(argv[i], "--max-clients") == 0 && i + 1 < argc) {
            max_clients = atoi(argv[++i]);
            if (max_clients < 1 || max_clients > MAX_CLIENTS) {
                fprintf(stderr, "--max-clients must be between 1 and %d\n", MAX_CLIENTS);
                return 2;
            }
        }
        else if (strcmp(argv[i], "--group") == 0 && i + 1 < argc) {
            group = atoll(argv[++i]);
            if (group <= 0 || (unsigned long long)group > GROUP_MAX) {
                fprintf(stderr, "--group must be between 1 and %llu\n",
                        (unsigned long long)GROUP_MAX);
                return 2;
            }
        }
        else if (strcmp(argv[i], "--snapshot-entries") == 0 && i + 1 < argc) {
            snapshot_entries = atol(argv[++i]);
            if (snapshot_entries < 0) {
                fprintf(stderr, "--snapshot-entries cannot be negative (0 disables)\n");
                return 2;
            }
        }
        else if (strcmp(argv[i], "--election-timeout") == 0 && i + 1 < argc) {
            if (parse_election(argv[++i], &timing.min_election_ms,
                               &timing.max_election_ms) != 0) {
                fprintf(stderr, "bad --election-timeout %s (want MIN[:MAX] in ms,"
                                " MAX at least MIN)\n", argv[i]);
                return 2;
            }
        }
        else if (strcmp(argv[i], "--heartbeat") == 0 && i + 1 < argc) {
            long long ms = atoll(argv[++i]);
            if (ms <= 0) { fprintf(stderr, "--heartbeat must be positive\n"); return 2; }
            timing.heartbeat_ms = (int64_t)ms;
        }
        else if (strcmp(argv[i], "--index-chunk") == 0 && i + 1 < argc) {
            index_chunk = atol(argv[++i]);
            if (index_chunk < 1 || index_chunk > 1000000) {
                fprintf(stderr, "--index-chunk must be 1..1000000 (documents per"
                                " staged-build entry)\n");
                return 2;
            }
        }
        else if (strcmp(argv[i], "--max-batch") == 0 && i + 1 < argc) {
            max_batch = atol(argv[++i]);
            if (max_batch <= 0) {
                fprintf(stderr, "--max-batch must be positive (bytes)\n");
                return 2;
            }
            /* Half the peer wire's own frame cap (server/peers.c), so a
             * batch plus its envelope can never be a frame the reader
             * refuses -- a window that works until the first full batch
             * would be the worst kind of accepted. */
            if (max_batch > 32L * 1024 * 1024) {
                fprintf(stderr, "--max-batch %ld is larger than the peer wire can promise"
                                " to carry (max %ld)\n", max_batch, 32L * 1024 * 1024);
                return 2;
            }
        }
        else if (strcmp(argv[i], "--read-threads") == 0 && i + 1 < argc) {
            /* `auto` is what the default already does, said out loud -- so a
             * deployment template can state the intent rather than a number
             * that would be wrong on the next machine size. */
            if (strcmp(argv[++i], "auto") == 0) { read_threads = -1; continue; }
            read_threads = atol(argv[i]);
            if (read_threads < 0) {
                fprintf(stderr, "--read-threads cannot be negative\n");
                return 2;
            }
            /* A ceiling, because every thread costs its own read buffers
             * and its own compiled-pattern cache, and a number larger than
             * the machine has cores is a number that only adds those. */
            if (read_threads > SERVER_MAX_READ_THREADS) {
                fprintf(stderr, "--read-threads %ld is more than this build will run"
                                " (max %d)\n", read_threads, SERVER_MAX_READ_THREADS);
                return 2;
            }
        }
        else if (strcmp(argv[i], "--write-thread") == 0 && i + 1 < argc) {
            write_thread = atol(argv[++i]);
            if (write_thread != 0 && write_thread != 1) {
                fprintf(stderr, "--write-thread is 0 (apply inline, as always) or 1\n");
                return 2;
            }
        }
        else if (strcmp(argv[i], "--read-offload-min") == 0 && i + 1 < argc) {
            read_min_docs = atol(argv[++i]);
            if (read_min_docs < 0) {
                fprintf(stderr, "--read-offload-min cannot be negative (documents)\n");
                return 2;
            }
        }
        else if (strcmp(argv[i], "--raft") == 0 && i + 1 < argc) {
            node_id = atoi(argv[++i]);
            if (node_id <= 0) { fprintf(stderr, "--raft needs a positive node id\n"); return 2; }
        }
        else if (strcmp(argv[i], "--raft-port") == 0 && i + 1 < argc) {
            raft_port = atoi(argv[++i]);
            if (raft_port <= 0 || raft_port > 65535) {
                fprintf(stderr, "--raft-port must be a port number\n");
                return 2;
            }
        }
        else if (strcmp(argv[i], "--bind") == 0 && i + 1 < argc) bind_host = argv[++i];
        else if (strcmp(argv[i], "--raft-bind") == 0 && i + 1 < argc) raft_bind = argv[++i];
        else if (strcmp(argv[i], "--raft-advertise") == 0 && i + 1 < argc) raft_advertise = argv[++i];
        else if (strcmp(argv[i], "--peer") == 0 && i + 1 < argc) {
            if (n_peers >= PEERS_MAX) {
                fprintf(stderr, "at most %d peers\n", PEERS_MAX);
                return 2;
            }
            peer_spec[n_peers++] = argv[++i];
        }
        else if (strcmp(argv[i], "--join") == 0 && i + 1 < argc) {
            if (n_seeds >= JOIN_MAX_SEEDS) {
                fprintf(stderr, "at most %d seeds\n", JOIN_MAX_SEEDS);
                return 2;
            }
            if (parse_seed(argv[++i], &seeds[n_seeds]) != 0) {
                fprintf(stderr, "bad --join %s (want HOST:PORT)\n", argv[i]);
                return 2;
            }
            n_seeds++;
        }
        else if (strcmp(argv[i], "--leave") == 0 && i + 1 < argc) {
            long long n = atoll(argv[++i]);
            if (n <= 0) { fprintf(stderr, "--leave needs a positive node id\n"); return 2; }
            leave_id = (uint64_t)n;
        }
        else { usage(argv[0]); return 2; }
    }

    /*
     * --leave is not a server at all: it asks a running cluster to drop
     * a member and exits. Nothing below this needs to have happened --
     * no directory, no instance, no log -- so it is answered first, and
     * a directory it was pointed at is left untouched.
     */
    if (leave_id) {
        if (!n_seeds) {
            fprintf(stderr, "--leave needs --join HOST:PORT: somebody has to be asked\n");
            return 2;
        }
        dbuf members = {0};
        char why[256];
        int rc = leave_cluster(seeds, n_seeds, leave_id, &members, why, sizeof why);
        dbuf_free(&members);
        if (rc != BJ_OK) {
            fprintf(stderr, "could not remove node %llu: %s\n",
                    (unsigned long long)leave_id, why);
            return 1;
        }
        fprintf(stderr, "nisaba: node %llu removed\n", (unsigned long long)leave_id);
        return 0;
    }

    if ((raft_port || n_peers || n_seeds) && node_id <= 0) {
        fprintf(stderr, "--raft-port, --peer and --join need --raft NODE_ID\n");
        return 2;
    }
    /* There is no Raft clock to set on a server that is not replicating,
     * and a flag that was silently ignored is a flag that looks like it
     * worked. */
    if ((timing.min_election_ms || timing.heartbeat_ms) && node_id <= 0) {
        fprintf(stderr, "--election-timeout and --heartbeat need --raft NODE_ID:"
                        " they set the Raft clock\n");
        return 2;
    }
    /* Same reasoning: there is no replication window on a server that
     * is not replicating. */
    if (max_batch && node_id <= 0) {
        fprintf(stderr, "--max-batch needs --raft NODE_ID: it sizes the replication"
                        " window\n");
        return 2;
    }
    /*
     * Reads move off the serving thread through the deferral path, and
     * that path is the replicated transport's: an unreplicated server
     * answers every request inline and has nowhere to park one. Refused
     * rather than accepted-and-ignored, which is the failure that looks
     * like a tuning flag that does nothing.
     */
    /*
     * A build with no threads at all -- both wasm targets -- says so rather
     * than starting and quietly answering every read inline. A fleet driver
     * that passes this flag to a wasip2 tenant needs to find out from the
     * flag, not from a latency graph.
     */
    if (read_threads > 0 && !SERVER_HAS_READ_THREADS) {
        fprintf(stderr, "--read-threads is not available in this build: wasm has no"
                        " threads, so every read is answered on the serving thread\n");
        return 2;
    }
    if (read_threads > 0 && node_id <= 0) {
        fprintf(stderr, "--read-threads needs --raft NODE_ID: a read is moved by being"
                        " deferred, and only a replicated server can defer one\n");
        return 2;
    }
    if (read_min_docs >= 0 && node_id <= 0) {
        fprintf(stderr, "--read-offload-min needs --raft NODE_ID: it sizes reads for"
                        " --read-threads\n");
        return 2;
    }
    /* The writer thread applies COMMITTED entries, and only a replicated
     * server has any: an unreplicated one applies inside the request
     * that carried the write, and there is nothing to hand a thread. */
    if (write_thread > 0 && !SERVER_HAS_WRITE_THREAD) {
        fprintf(stderr, "--write-thread is not available in this build: wasm has no"
                        " threads, so every entry is applied on the serving thread\n");
        return 2;
    }
    if (write_thread > 0 && node_id <= 0) {
        fprintf(stderr, "--write-thread needs --raft NODE_ID: only a replicated"
                        " server applies committed entries\n");
        return 2;
    }
    /* One client and no poll loop: --stdio turns the clock by spinning,
     * and a spin racing a thread is a timeout dressed as concurrency.
     * There is also nobody to isolate the applies FROM. */
    if (write_thread > 0 && use_stdio) {
        fprintf(stderr, "--write-thread does not fit --stdio: one client, no"
                        " poll loop, nobody to isolate the applies from\n");
        return 2;
    }
#if SERVER_HAS_WRITE_THREAD
    /* ON unless declined, wherever it can exist: the isolation is the
     * default for the same reason the reader threads' is -- shipping it
     * off means nobody gets the fix. */
    if (write_thread < 0) write_thread = (node_id > 0 && !use_stdio) ? 1 : 0;
#else
    if (write_thread < 0) write_thread = 0;
#endif
#if SERVER_HAS_READ_THREADS
    /*
     * ---- THE DEFAULT IS NOW ON -------------------------------------------
     *
     * `auto` -- min(4, what the machine can spare) -- for any replicated
     * server that did not say otherwise. Off was the right default while
     * this was new; it is the wrong one now, because shipping it off means
     * nobody gets the fix. What the fix is worth, measured: one client
     * running an unindexed scan took eight connections of point reads from
     * 52,389 in three seconds to 1,992 -- FOUR PERCENT -- and their median
     * from 0.37ms to 11.57ms, which is one whole scan. With workers the same
     * eight hold 100-104% of idle throughput and scan throughput does not
     * fall; more than one also scales scanning about to the core count (4.4x
     * with eight workers on six cores).
     *
     * FOUR, not the whole machine: the measurements above flatten near the
     * core count and each worker costs ~2.3MB, so four is where the curve
     * stops paying and the clamp below takes it lower on a smaller box.
     *
     * WHAT THE GATE FOR THIS WAS, since a default is a promise: four
     * consecutive hours of sanitized soaking (2x TSan, 2x ASan) with drops,
     * compaction, index churn and snapshot installs interleaved, a member
     * killed every four seconds and half of those kills taking the leader --
     * 8.3 million offloaded reads, 1,360 installs adopted, 658 of which had
     * to drain a worker out of a read view, 31,168 drains in total, and not
     * one violation, sanitizer report or halt.
     *
     * ONLY WHERE IT CAN WORK. A read is offloaded by being DEFERRED, and
     * only a replicated server can defer one -- so an unreplicated server
     * stays serial, as does --stdio, which has no poll loop to wake. Those
     * are not silent: asking for threads there is already a refusal above,
     * and this only ever turns them on where they are available.
     */
    if (read_threads < 0) {
        read_threads = 0;
        if (node_id > 0 && !use_stdio) {
            long cpus = sysconf(_SC_NPROCESSORS_ONLN);
            long room = cpus > 2 ? cpus - 2 : 1;
            read_threads = room < 4 ? room : 4;
            auto_threads = 1;
        }
    }

    /*
     * SIZED TO THE MACHINE, and lowered rather than refused.
     *
     * Oversubscription is measurably worse here, not merely wasteful. On a
     * six-core box holding 50,000 documents, eight workers ran ONE scanner
     * at 85 scans/s where four ran it at 87, and two scanners at 153/s
     * where four ran them at 168: past the cores there are, another worker
     * takes the serving thread's turn and hands a scan nothing back.
     *
     * Two spare, not one. The serving thread accepts, replicates, applies
     * and answers every short read -- the whole point being that it stays
     * responsive while a scan runs -- and the answers still have to be
     * assembled and written by it.
     *
     * On a machine too small to spare two, ONE worker rather than none:
     * this is a latency-isolation feature first, and one thread that is
     * not the serving thread delivers that at any core count. Lowered
     * loudly, because a benchmark that asked for eight and got two must
     * read its number as two.
     */
    if (read_threads > 0) {
        long cpus = sysconf(_SC_NPROCESSORS_ONLN);
        long room = cpus > 2 ? cpus - 2 : 1;
        if (cpus > 0 && read_threads > room) {
            fprintf(stderr, "--read-threads %ld is more than %ld cpu(s) can run:"
                            " using %ld\n", read_threads, cpus, room);
            read_threads = room;
        }
    }
#endif
    /*
     * Raft's own requirement, refused rather than run: broadcast time <<
     * election timeout. A leader that beats no oftener than the others'
     * shortest patience is deposed on a schedule, and the cluster spends
     * its life electing -- a failure that looks like everything being
     * slow rather than like a bad number, which is why it is checked
     * here where the number is still in somebody's hand. Half is the
     * loosest ratio worth allowing: it gives a leader two chances to be
     * heard inside the tightest possible window.
     */
    {
        replica_timing chk = timing;
        replica_timing_resolve(&chk);
        if (chk.heartbeat_ms * 2 > chk.min_election_ms) {
            fprintf(stderr, "--heartbeat %lld is too slow for an election timeout of"
                            " %lld: it must be at most half\n",
                    (long long)chk.heartbeat_ms, (long long)chk.min_election_ms);
            return 2;
        }
    }
    /*
     * BOTH IS A CONTRADICTION, refused rather than resolved by argv
     * order. --peer states the whole member set from outside; --join
     * asks the cluster what the set IS. A node given both would boot
     * with one answer and then be told another, and which it ended up
     * with would depend on how the flags happened to be typed.
     */
    if (n_peers && n_seeds) {
        fprintf(stderr, "--peer and --join are two ways to learn the same thing:"
                        " use one\n");
        return 2;
    }
    /* A joiner announces an address, and it is the one the others will
     * use forever after -- it goes into the log with its record. */
    if (n_seeds && !raft_port) {
        fprintf(stderr, "--join needs --raft-port: it is the address this node"
                        " announces\n");
        return 2;
    }
    /* A member that cannot be reached is a member nothing can replicate
     * to: it would vote, and then silently never receive an entry. */
    if (n_peers && !raft_port) {
        fprintf(stderr, "--peer needs --raft-port: the others have to reach this one\n");
        return 2;
    }
    /* --stdio is one client and no poll loop, so nothing would ever read
     * a peer socket. Refused rather than half-working. */
    if ((raft_port || n_peers || n_seeds) && use_stdio) {
        fprintf(stderr, "--stdio cannot join a cluster: there is no poll loop to"
                        " serve peers with\n");
        return 2;
    }
    /* The peer-wire flags describe a peer wire; without --raft-port
     * there is none for them to describe. */
    if ((strcmp(raft_bind, "127.0.0.1") != 0 || raft_advertise) && !raft_port) {
        fprintf(stderr, "--raft-bind and --raft-advertise need --raft-port:"
                        " they describe the peer wire\n");
        return 2;
    }
    /*
     * The address of record must be dialable. peers_self_host feeds the
     * member record a bootstrap or a join writes into the log, and the
     * others dial what the log says forever after -- so a wildcard bind
     * with nothing advertised would write down an address that reaches
     * nobody, and the failure would look exactly like a slow follower.
     */
    if (raft_port && !raft_advertise && strcmp(raft_bind, "0.0.0.0") == 0) {
        fprintf(stderr, "--raft-bind 0.0.0.0 is where to LISTEN, not where the"
                        " others dial: add --raft-advertise HOST\n");
        return 2;
    }

    int dirfd = open(".", O_RDONLY);
    if (dirfd < 0) { perror("open ."); return 1; }

    /*
     * The preopen is the INSTANCE's root: the databases are directories
     * under it, and nothing of the database format lives in it directly.
     * The log does, when this is a replica -- one log for the whole
     * instance, beside the databases it replicates.
     */
    /* The INSTANCE's namespace, not a database's: flat names are the
     * root's own files (the log, the snapshot store), `db/file` reaches
     * one level down -- which is what lets one namespace carry a whole
     * instance through a snapshot (instns.h). */
    bj_ns ns;
    if (instns_open(dirfd, &ns) != BJ_OK) {
        fprintf(stderr, "cannot open the directory\n");
        return 1;
    }
    if (root_holds_a_database(dirfd)) {
        fprintf(stderr,
                "this directory is a DATABASE, not a directory of them: it has a "
                DC_CATALOG_FILE ".\n"
                "  A server holds an instance now -- one folder, a subdirectory per "
                "database.\n"
                "  Move its files into a subdirectory named for the database and "
                "serve the parent.\n");
        instns_free(&ns);
        return 1;
    }

    root_state *rst = root_new(dirfd);
    dbi_root rootops;
    dbi *inst = NULL;
    int e = rst ? BJ_OK : BJ_ERR_OOM;
    if (!e) {
        root_fill(rst, &rootops);
        e = dbi_open(&rootops, order, &inst);
    }
    if (e != BJ_OK) {
        fprintf(stderr, "cannot open the instance: %s\n", dc_strerror(e));
        root_free(rst);
        instns_free(&ns);
        return 1;
    }

    /*
     * The disk an interrupted operation wasted, reclaimed before serving
     * rather than whenever somebody next happens to open that database.
     * Every DDL op leaves files nothing references if it is killed
     * part-way, and every one of them says "an orphan the sweep collects" --
     * this is where the sweeping is asked for (dbs_sweep_orphans does it,
     * per database, on the open below).
     *
     * Deliberately BEFORE the replica: replay applies entries, and a
     * database swept afterwards would be swept while the log's own work
     * was in flight. Nothing has been served yet either way.
     */
    (void)dbi_sweep_all(inst);

    /*
     * The peer transport, if this member has anyone to talk to. It comes
     * before the node because the node's member set is built from it --
     * one place the cluster's shape is stated, and it is this one.
     */
    peers *px = NULL;
    if (raft_port) {
        if (peers_new(&px) != BJ_OK ||
            peers_listen(px, raft_bind, raft_port) != BJ_OK ||
            (raft_advertise && peers_set_advertised(px, raft_advertise) != BJ_OK)) {
            fprintf(stderr, "cannot listen for peers on %s:%d\n", raft_bind, raft_port);
            peers_free(px);
            dbi_close(inst);
            root_free(rst);
            instns_free(&ns);
            return 1;
        }
        for (int i = 0; i < n_peers; i++) {
            uint64_t id = 0;
            char host[PEERS_HOST_MAX];
            int pport = 0;
            if (parse_peer(peer_spec[i], &id, host, sizeof host, &pport) != 0 ||
                (uint64_t)node_id == id ||
                peers_add(px, id, host, pport) != BJ_OK) {
                fprintf(stderr, "bad --peer %s (want ID@HOST:PORT, and not this node)\n",
                        peer_spec[i]);
                peers_free(px);
                dbi_close(inst);
                root_free(rst);
                instns_free(&ns);
                return 1;
            }
        }
    }

    /*
     * Asking to be let in, before there is a node to be let in WITH.
     *
     * The set that comes back is what this node boots with, and that
     * ordering is the point rather than an accident: a joiner that
     * started as a group of one would elect itself, at a term of its own
     * choosing, and then meet a cluster that already has a leader. It
     * boots knowing it is a learner among voters instead.
     *
     * After peers_listen, so the leader's first AppendEntries -- which
     * can arrive the instant the CONFIG entry commits -- has somewhere
     * to land.
     */
    dbuf members = {0};
    if (n_seeds) {
        /*
         * A MEMBER THAT HAS LOST ITS DISK MAY NOT COME BACK AS ITSELF, and
         * this is the join path's half of that rule.
         *
         * ASKED BEFORE THE JOIN, which is the whole subtlety. Afterwards
         * "is this id already a member" is true of a brand-new member too,
         * the join having just made it one -- so the one moment the question
         * can be told apart from its own answer is now. Blank directory,
         * plus a cluster that has history, plus an id that cluster ALREADY
         * has: that is a member whose files are gone, and letting it back in
         * under its old id readmits a voter with no memory of what it
         * promised. A blank directory whose id the cluster does NOT have is
         * an ordinary new member, and joining is exactly how it should
         * arrive.
         *
         * Silence is not an answer here either: a seed that cannot be
         * reached will refuse the join a moment later anyway, and this
         * check does not get to decide on nothing.
         */
        int blank = 0;
        if (replica_directory_is_blank(rst, &blank) == BJ_OK && blank) {
            for (int i = 0; i < n_seeds; i++) {
                int has_history = 0, is_member = 0;
                if (!replica_ask_identity(seeds[i].host, seeds[i].port,
                                          (uint64_t)node_id, &has_history,
                                          &is_member, NULL)) continue;
                if (!has_history || !is_member) continue;
                fprintf(stderr,
                    "nisaba: refusing to join: %s:%d already has node %d in its"
                    " cluster, and this directory is empty.\n"
                    "  A member that has lost its disk cannot come back as"
                    " itself: its log, its term and its vote went with the"
                    " disk, so it would vote a second time in terms it has"
                    " already voted in and could elect a log that is missing"
                    " committed entries.\n"
                    "  Join under a NEW id instead -- --raft <a fresh id>"
                    " --join %s:%d -- and remove the old one with --leave %d"
                    " once it is caught up.\n",
                    seeds[i].host, seeds[i].port, node_id,
                    seeds[i].host, seeds[i].port, node_id);
                fflush(stderr);
                dbuf_free(&members);
                peers_free(px);
                dbi_close(inst);
                root_free(rst);
                instns_free(&ns);
                return 1;
            }
        }

        char why[256];
        /* What the joiner announces is the address of record --
         * peers_self_host, which --raft-advertise overrode when the
         * bind address was not the dialable one. */
        e = join_cluster(seeds, n_seeds, (uint64_t)node_id,
                         peers_self_host(px), raft_port,
                         &members, why, sizeof why);
        if (e != BJ_OK) {
            fprintf(stderr, "could not join: %s\n", why);
            dbuf_free(&members);
            peers_free(px);
            dbi_close(inst);
            root_free(rst);
            instns_free(&ns);
            return 1;
        }
        fprintf(stderr, "nisaba: node %d admitted, as a learner until it catches up\n",
                node_id);
        fflush(stderr);
    }

    replica *rep = NULL;
    if (node_id > 0) {
        e = replica_open(&ns, inst, (uint64_t)node_id, px,
                         members.data, (uint32_t)members.len, now_ms(),
                         rst, (uint64_t)snapshot_entries, (uint64_t)group,
                         &timing, &rep);
        if (e != BJ_OK) {
            /* A refusal has already said why, in full. Anything else needs
             * naming, and "cannot open the log" would be a second and
             * wrong diagnosis printed over the first. */
            if (e != REPLICA_REFUSED)
                fprintf(stderr, "cannot open the log: %s\n", dc_strerror(e));
            peers_free(px);
            dbi_close(inst);
            root_free(rst);
            instns_free(&ns);
            return 1;
        }
        if (max_batch) replica_set_max_batch(rep, (uint32_t)max_batch);
        if (index_chunk) replica_set_index_chunk(rep, (uint32_t)index_chunk);
        if (write_thread > 0) {
            int wte = replica_set_write_thread(rep, 1);
            if (wte != 0) {
                fprintf(stderr, "cannot start the writer thread: %s\n", dc_strerror(wte));
                replica_close(rep);
                dbi_close(inst);
                root_free(rst);
                instns_free(&ns);
                return 1;
            }
        }
        if (read_threads >= 0 || read_min_docs >= 0) {
            int rte = replica_set_read_offload(rep, (int)read_threads,
                                               (int64_t)read_min_docs);
            if (rte != 0) {
                fprintf(stderr, "cannot start %ld reader thread(s): %s\n",
                        read_threads, dc_strerror(rte));
                replica_close(rep);
                dbi_close(inst);
                root_free(rst);
                instns_free(&ns);
                return 1;
            }
        }
        /* What the LOG says, which is not necessarily what argv said: a
         * restarted member's cluster comes from its own CONFIG entries,
         * and a --peer list that disagrees has already lost. */
        uint32_t others = replica_peer_count(rep);
        fprintf(stderr, "nisaba: node %d, replicating (%u peer(s))\n", node_id, others);
        if (others && !px) {
            fprintf(stderr, "nisaba: the log names %u other member(s) and there is no"
                            " --raft-port to reach them with\n", others);
        }
        fflush(stderr);
    }
    dbuf_free(&members);

    int rc = 0;
    if (use_stdio) {
        rc = serve(inst, rep, STDIN_FILENO, STDOUT_FILENO) == 0 ? 0 : 1;
    } else {
#if defined(NISABA_SOCKETS)
        int srv = listen_on(bind_host, port);
        if (srv < 0) { rc = 1; goto done; }
        /*
         * Said only when there was something to say, because it is not
         * routine: a swept file is a file an interrupted DDL op left behind
         * -- an index built but never adopted, a compaction's generation
         * abandoned part-way -- so a number here means the last run of this
         * process did not finish something, and silently tidying that away
         * would hide it. Zero is the normal answer and prints nothing.
         */
        if (dbi_swept(inst)) {
            fprintf(stderr, "nisaba: collected %llu unreferenced file(s) left by an"
                            " interrupted operation\n",
                    (unsigned long long)dbi_swept(inst));
        }
        /* The line the tests (and a person) wait for: it means bound and
         * listening, not merely started. */
        fprintf(stderr, "nisaba: serving %s:%d (max %d clients, idle timeout %ds)\n",
                bind_host, port, max_clients, idle_seconds);
        /* Always said now that it is the default, and it says WHERE the
         * number came from: threads that appear after an upgrade have to be
         * explicable from the log alone, and so does a number the machine
         * lowered. */
        if (read_threads > 0) {
            fprintf(stderr, "nisaba: %ld reader thread(s)%s for scans of more than"
                            " %lld documents\n", read_threads,
                    auto_threads ? " (auto, from this machine's cpus)" : "",
                    (long long)(read_min_docs >= 0 ? read_min_docs
                                                   : REPLICA_READ_MIN_DOCS));
        }
        /* Same rule as the reader threads' line: a thread that appears
         * after an upgrade has to be explicable from the log alone. */
        if (rep && write_thread > 0)
            fprintf(stderr, "nisaba: writer thread (committed entries apply off"
                            " the serving thread)\n");
        fflush(stderr);
        rc = serve_forever(&inst, rep, px, srv, max_clients, idle_seconds,
                           &rootops, order, rst) == 0 ? 0 : 1;
        close(srv);
#else
        (void)port;   /* accepted and refused, rather than not accepted */
        (void)bind_host;
        (void)max_clients;
        (void)idle_seconds;
        (void)auto_threads;
        fprintf(stderr,
                "this build has no sockets (wasm32-wasip1 has none at all);"
                " use --stdio\n");
        rc = 2;
#endif
    }

#if defined(NISABA_SOCKETS)
done:
#endif
    /* The node before the instance: it holds plans that point at the
     * collections dbi_close is about to free. The transport after the
     * node, which borrows it; the root state after the instance, which
     * holds the fd of every database the instance had open. */
    replica_close(rep);
    peers_free(px);
    dbi_close(inst);
    root_free(rst);
    instns_free(&ns);
    close(dirfd);
    return rc;
}
