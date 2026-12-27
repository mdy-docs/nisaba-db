/*
 * snapcopy.h -- copying a snapshot's files without holding the server up.
 *
 * WHY THERE IS NOTHING TO LOCK. The database's files only grow. Every
 * commit boundary in one is a complete state that no later write touches:
 * a failed write is rewound to the boundary it began at and no further, a
 * compaction writes files of new names, and a dropped file lives on behind
 * the handle that has it open. So "the state at index N" is each file's
 * length at the moment N had been applied and nothing after it had, and
 * copying that much of each can take as long as it likes, with writes
 * landing beyond it all the while.
 *
 * THE JOURNAL IS THE EXCEPTION. It is two slots rewritten in turn, so its
 * bytes are taken there and then (sc_add_bytes). It is a few hundred.
 *
 * AND MOST OF IT IS THERE ALREADY. The same growth means the last
 * snapshot's copy of a file is the first part of this one's. So that copy
 * is given a second name -- a hard link -- and only what has been written
 * since is appended to it. The new snapshot is still ordinary whole files
 * with ordinary checksums: nothing that reads one can tell.
 *
 * What that costs is a rule. Two generations now share bytes, and while a
 * copy is under way the committed one's file is LONGER than its manifest
 * says. Its own bytes are never touched, so whoever reads it reads as much
 * as the manifest records and no more, and a copy that ended half-way is
 * cut back -- by sc_abandon, or after a crash by sc_trim, before the store
 * is asked whether the files are the size they should be.
 *
 * One thread per copy, which touches its own handles and nothing of the
 * engine's. On a target with no threads the same work is done by sc_step,
 * a slice at a time, from the loop.
 */
#ifndef NISABA_SERVER_SNAPCOPY_H
#define NISABA_SERVER_SNAPCOPY_H

#include <stdint.h>

#include "bjio.h"
#include "bjns.h"

typedef struct snapcopy snapcopy;

/* Give the file `from` a second name. Anything but BJ_OK means it cannot be
 * done here, and the file is copied instead. */
typedef int (*sc_link)(bj_ns *ns, const char *from, uint32_t from_len,
                       const char *to, uint32_t to_len);

/* The copy the last snapshot has of a file. */
typedef struct {
    const char *name;
    uint32_t    name_len;
    uint64_t    size;           /* both as its manifest has them */
    uint32_t    crc;
    /* The source is known to be the file that was copied, with more written
     * after it, so its ends are compared and not all of it. */
    int         trusted;
} sc_base;

/* `ns` is borrowed. Only its `open` is used off the calling thread, and
 * `link`, which may be NULL: nothing is shared then. */
snapcopy *sc_new(bj_ns *ns, sc_link link);

/* Copy the first `size` bytes of `src` to `dst`. Takes `src` over, whether
 * or not it succeeds: it is closed when the copy ends. `base` may be NULL;
 * one that turns out not to be the start of `src` is not used. */
int sc_add(snapcopy *c, bj_io *src, uint64_t size, const char *dst, uint32_t dst_len,
           const sc_base *base);

/* Write `len` bytes to `dst`. They are copied before this returns. */
int sc_add_bytes(snapcopy *c, const uint8_t *bytes, uint32_t len,
                 const char *dst, uint32_t dst_len);

/* Begin. Nothing may be added afterwards. */
int sc_start(snapcopy *c);

/* Advance a copy that has no thread by about `budget` bytes. Does nothing
 * to one that has. */
void sc_step(snapcopy *c, uint64_t budget);
int  sc_threaded(const snapcopy *c);

/* Whether it has ended, and how: BJ_OK means every file is durable under
 * its name. A source shorter than it was is BJ_ERR_EOF. */
int sc_done(const snapcopy *c, int *rc);

/* What file `i` holds, once ended. In the order they were added. */
uint32_t    sc_count(const snapcopy *c);
const char *sc_name(const snapcopy *c, uint32_t i, uint32_t *len);
uint64_t    sc_size(const snapcopy *c, uint32_t i);
uint32_t    sc_crc(const snapcopy *c, uint32_t i);
/* The bytes it had to write, of all of them. */
uint64_t    sc_written(const snapcopy *c);

/* Ask it to stop soon. It still has to be waited for, by sc_done. */
void sc_cancel(snapcopy *c);

/* Stop it, wait for it, and undo it: every file it made is removed, and
 * every one it lengthened is cut back. The caller still frees it. */
void sc_abandon(snapcopy *c);

/* Stop it, wait for it, and close everything it held. */
void sc_free(snapcopy *c);

/*
 * The sizes a manifest records, in its order, as many as `cap`; returns how
 * many there are, or a negative error.
 */
int64_t sc_manifest_sizes(const uint8_t *manifest, uint32_t len, uint64_t *sizes, uint32_t cap);

/* Cut a generation's file back to the size its manifest has, if a copy that
 * never finished left it longer. */
int sc_trim(bj_io *io, uint64_t size);

#endif /* NISABA_SERVER_SNAPCOPY_H */
