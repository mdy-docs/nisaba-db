# Clustering: membership, addresses, join/leave

How a nisaba-db cluster grows, shrinks, and finds its members. The design
goal is *"if you want more, add more"*: a new member needs three facts —
its id, its own listen address, and one seed address — and everything
else flows through the replicated log.

**A cluster is `nisaba-server` processes**, started with `--raft`. The
flags and the wire are in [`db-server.md`](db-server.md); this is what they
do and why. The decisions are `raft_node`'s (`engine/include/raft_node.h`)
and `server/replica.c` carries them out.

There used to be a second host for the same node, in JavaScript
(`nisaba/raft`, `nisaba/replicated` and the modules around them), for a
cluster of Node processes embedding the engine. It is gone: every rule about
restarts, snapshots and joining had to be kept right twice. An application
that embedded it runs `nisaba-server` beside itself and connects with
`nisaba/server-client`.

## The one design rule: the log is the address book

Cluster membership travels through the log as CONFIG entries whose
payload is a list of **member records**:

```js
{ members: [ { id: 1, host: "10.0.0.1", port: 7001 },
             { id: 2, host: "10.0.0.2", port: 7001 }, ... ] }
```

Not bare ids — records, with addresses. A member learns the set from one
of four places, and they all end in the same call (`rn_set_members`):

- **bootstrap** — the `--peer` list on the command line,
- **apply** — a CONFIG entry committing (the etcd convention: adopted
  when applied, one change in flight at a time, committed under the
  *old* quorum),
- **restart** — the last CONFIG entry in the log known to have committed,
  or the set its snapshot recorded, wins over `--peer` (so a
  stale boot config cannot regress a cluster),
- **snapshot install** — the leader's manifest carries the records, so
  a blank-disk member learns the whole cluster shape with its data.

The server's peer table is set from the same records, so **it can never
drift from the log** — there is no separate address book to administer,
back up, or reconcile.

Extra fields on a member record ride through untouched. `voting: false`
marks a **learner** — see below.

## Growing: join via any node

A joiner knows *addresses*, not ids. Any member can be asked: one that is
not the leader refuses with the leader's id **and address**, which it knows
from the records, and the leader answers with the adopted member list once
the CONFIG entry commits.

```sh
nisaba-server --port 8100 --raft 4 --raft-port 9004 \
              --join 127.0.0.1:9001 --join 127.0.0.1:9002
```

What happens underneath: the joiner tries each seed, follows the
leader redirect, and retries through elections. Once the CONFIG entry
commits, every member has the newcomer's address; the leader starts replicating
to it immediately — ordinary AppendEntries if the log still reaches
back far enough, an automatic full snapshot install if not. Failed or
lost replies are safe: **re-joining with an identical record is
idempotent** and appends nothing.

**Bootstrapping the first member**: start it with `--raft 1 --raft-port N`
and no `--peer`. It is a cluster of one, and others join it.

**Restarts need no join.** A node that has been a member boots from its
own disk: the log's CONFIG entry, or the snapshot below it, restores ids
and addresses (even with no `--peer`), and it rejoins
replication as itself. Before either has reached it, `nisaba-server` goes
by the set its join answered with, which it keeps in `__joined__.bj`. A server
started on a restored backup is a new cluster, and goes by its own flags
(`docs/s3-backup.md`).

**Replacing a dead node** is either flavor: boot a blank disk with the
dead node's id (the leader detects the regression and snapshot-installs
it — no membership change at all), or `--leave` the dead id and
`--join` with a fresh one.

## Learners: join safely, vote when ready

A **new member always enters as a learner** (`voting: false` on its
record — `join` forces this regardless of what the request claims). A
learner receives everything a voter does — AppendEntries, snapshot
installs, the whole log — but:

- it carries **no quorum weight**: commit arithmetic and election
  majorities run over voters only, so adding capacity never thins the
  failure margin while the newcomer is still syncing;
- it **never campaigns**: election timeouts are inert on a learner;
- it **refuses votes**, pre-vote and real, even if a stale-config
  candidate asks.

**Promotion is automatic.** On every replication success the leader
checks whether a learner's match index covers the commit index — "has
everything committed" — and if so proposes the same record with
`voting: true`. That CONFIG entry commits under the existing electorate
and, once applied, the ex-learner counts and campaigns like anyone
else. If another membership change is in flight at that moment, the
promotion simply retries on the next replication success. Promotion is
the only *automatic* membership change in the system, and it can only
ever widen the electorate with a replica proven current.

Practical consequences:

- The add-a-node timeline is: `--join` → CONFIG(learner) commits
  under the old quorum → catch-up (AppendEntries or snapshot install)
  → CONFIG(voter) commits → full member. Both entries are visible in
  the log.
- A re-join of an existing member (address change, retry after a lost
  reply) keeps its current voting status — an established voter is not
  demoted by re-announcing itself.
- A member set proposed by bare ids inherits the known records, flag
  included (`raft_members_merge`): a learner cannot be promoted, or an
  address erased, by leaving a field out.
- The quorum-math caveat from the previous section is now closed: the
  brief thin-margin window no longer exists, because the newcomer only
  joins the electorate after it is provably caught up.

## Shrinking: leave

```sh
nisaba-server --leave 3 --join 127.0.0.1:9001
```

From the departing node itself (graceful decommission) or from an admin
naming a dead node. The removed node steps down if it was leader, stops
campaigning once it applies its own removal, and never disrupts the
survivors even if it *doesn't* learn of the removal (a healthy leader
refuses pre-votes). Removing an already-absent id
is idempotent. Shut the process down afterwards; that part is yours.

**Removing the leader** from a group of two is the one case with a trap in
it. Membership takes effect at APPLY, so the survivor holds the removal entry
under the old set, whose quorum needs the member that is leaving. It does not
have to be told the entry committed: with two voters, holding an entry the
leader also holds IS the commit, so the survivor records it as one before it
replies. The departing leader still replicates before it steps down, which is
what tells the others in a larger group.

Shut the removed process down once the leave has reported success, not
before: until then its vote may still be needed.

## Watching one

`ping` is answered by every member, whatever its role, and on a cluster it
says what the member is: its role, the leader it knows, how far its log goes,
how much has committed and how much it has applied
([`db-server.md`](db-server.md)). Two fields are worth an alert if they stay
set: `restoring`, while a snapshot from the leader is being put in place, and
`voteHeld`, a member that came up with an empty log and is not voting until
it has been caught up.

A member that cannot apply a committed entry stops rather than diverge, and
says why on stderr.

## Semantics and honest caveats

- **One change at a time.** A second change while one is in
  flight is refused (`{ retry: true }` on the wire, and the joiner
  retries). This serialization is what makes single-server changes safe
  without joint consensus. A freshly elected leader refuses the same way
  until its term's first entry has applied, because the log it inherited
  may hold a change that has not taken effect yet.
- **Quorum math moves only at promotion.** A joiner is a learner until
  caught up, so adding a member never thins the failure margin; the
  electorate grows only when the promotion CONFIG entry applies.
- **Full-set replacement.** CONFIG entries carry the complete member list.
- **Addresses are as fresh as the last CONFIG entry.** A node that
  changes address rejoins with its new one (`join` upserts). Snapshot
  manifests carry the *current* set — exact whenever changes are
  committed and settled, which is the only time to snapshot anyway.
- **Join is an ops action, not a hot path.** It is one call to an address,
  on a connection of its own; steady-state traffic uses the peers' own.