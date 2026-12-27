/*
 * server/instns.h — the INSTANCE's namespace: the root directory, with
 * exactly one level of nesting allowed.
 *
 * bjns_posix deliberately refuses a '/' in a name — a bj_ns is ONE
 * directory and a name that walked out of it would escape the scope.
 * That rule is right and stays; this is a second namespace with a
 * different, equally deliberate scope: the ROOT of an instance, whose
 * files live both in the root itself (the log, the snapshot store's
 * generations) and one level down (each database's files). A snapshot of
 * an instance has to name both kinds through ONE namespace, because the
 * raft node opens generation files and live files through the single
 * bj_ns it was given (raft_node.h's serve and adopt paths).
 *
 * So a name here is either `file` or `db/file` — never absolute, never
 * `..`, never deeper — validated on every call, syscall-resolved by
 * openat/unlinkat which take multi-component relative paths natively and
 * under both WASI targets. Opening `db/file` with BJ_NS_CREATE creates
 * the directory too: an install restoring a database this member has
 * never had must be able to make the place it goes.
 *
 * ONE OPENER PER DIRECTORY still holds, by the same process ownership
 * root.h states: this process owns the root and everything under it.
 */
#ifndef NISABA_SERVER_INSTNS_H
#define NISABA_SERVER_INSTNS_H

#include "bjns.h"

/* Fill `out` with a namespace over `rootfd`. The fd is BORROWED and must
 * outlive the namespace. Free with instns_free. */
int  instns_open(int rootfd, bj_ns *out);
void instns_free(bj_ns *ns);

/*
 * Give a file a second name (snapcopy.h's sc_link). BJ_ERR_STATE where the
 * filesystem has no such thing.
 *
 * Opening with BJ_NS_TRUNC respects it: a file that has another name is
 * replaced rather than emptied, so what is written under one name can never
 * be the end of what is kept under the other.
 */
int instns_link(bj_ns *ns, const char *from, uint32_t from_len,
                const char *to, uint32_t to_len);

/* Move a file onto another name, replacing what is there. Makes the directory
 * it goes to, as BJ_NS_CREATE does. The NAMES are the caller's to sync. */
int instns_rename(bj_ns *ns, const char *from, uint32_t from_len,
                  const char *to, uint32_t to_len);

/*
 * Which file a name stands for, so that a later one of the same name can be
 * told from it. The creation time is what makes it an identity: a number
 * alone is used again as soon as its file is deleted. Returns 0 where that
 * cannot be had, and then nothing is known.
 */
typedef struct { uint64_t dev, ino, sec, nsec; } inst_ident;
int instns_ident(const bj_ns *ns, const char *name, uint32_t name_len, inst_ident *out);

#endif /* NISABA_SERVER_INSTNS_H */
