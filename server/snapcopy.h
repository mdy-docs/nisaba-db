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

/* `ns` is borrowed, and only its `open` is used, off the calling thread. */
snapcopy *sc_new(bj_ns *ns);

/* Copy the first `size` bytes of `src` to `dst`. Takes `src` over, whether
 * or not it succeeds: it is closed when the copy ends. */
int sc_add(snapcopy *c, bj_io *src, uint64_t size, const char *dst, uint32_t dst_len);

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

/* Ask it to stop soon. It still has to be waited for, by sc_done. */
void sc_cancel(snapcopy *c);

/* Stop it, wait for it, and close everything it held. */
void sc_free(snapcopy *c);

#endif /* NISABA_SERVER_SNAPCOPY_H */
