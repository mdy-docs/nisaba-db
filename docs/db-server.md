# The database server

A process that holds one directory — an INSTANCE, with a subdirectory per
database — and answers binjson frames over a socket, with no JavaScript in
it at all. It is the same C the browser and Node builds link:
`server/main.c` adds a `main()` and a transport, and nothing else.

The deployment target is **`wasm32-wasip2`**, run by `wasmtime run`. The
native build exists so the same code runs wherever a `cc` does, and the
`wasm32-wasip1` build exists because it proves the transport does not
depend on sockets (preview1 has none).

## Building and running

```sh
./build/build-server.sh              # wasm32-wasip2  (sockets + --stdio)
./build/build-server.sh --native     # a native binary, same sources
./build/build-server.sh --wasip1     # wasm32-wasip1, --stdio only
```

The ROOT directory is the working directory (native) or the preopen
mapped to `.` (WASI). One process per root, for its whole lifetime:

```sh
wasmtime run -S inherit-network --dir ~/.nisaba::. \
  build/lib/nisaba-server-wasip2.wasm --port 8097

cd ~/.nisaba && nisaba-server --port 8097          # or natively
cd /tmp/brand-new && nisaba-server --port 8097     # an empty directory is an empty instance
nisaba-server --stdio                              # frames on stdin/stdout
```

**There is deliberately no `--dir` flag.** Under WASI the host grants
exactly one directory and names it `.` — so a flag here would be a
second place the same fact is decided, on the same command line as the
host's own. Point the host at the directory, or `cd` into it.

```
~/.nisaba/                 the root -- one process owns it
├── analytics/             a database: its own catalog and files
│   ├── __catalog__.bj
│   └── coll-events.bj
├── billing/
│   └── ...
├── __wal__.bj             the log, with --raft ... until the first snapshot
├── __snap__-3-f0.bj       ...after which: the newest generation's files,
├── __snap__-3.manifest.bj    its manifest (the commit point),
└── __snap__-log-3.bj         and the compacted log, based at its boundary
```

**A directory that is itself a database is refused**, with the sentence
saying to move its files into a subdirectory named for the database and
serve the parent. A server that quietly reinterpreted one as a root would
open an instance with no databases in it, standing on top of somebody's
data and reporting nothing wrong.

| Flag | |
| --- | --- |
| `--port N` | TCP listener (default 8097, on loopback). Needs sockets: wasip2 or native |
| `--bind HOST` | where the client wire listens (default 127.0.0.1). Widen it consciously: there is no auth on this wire, so a wider bind belongs behind a gateway or a private network |
| `--stdio` | frames on stdin/stdout. Every target, including wasip1 |
| `--order N` | B+ tree order for files this process **creates** (default 32, min 3) |
| `--max-clients N` | connections held at once (default and ceiling 64) |
| `--idle-timeout N` | seconds of silence before a connection's slot is taken back (default 60; 0 disables) |
| `--raft ID` | this process is a cluster member with that node id |
| `--raft-port N` | where the other members reach this one |
| `--raft-bind HOST` | where the peer wire listens (default 127.0.0.1) |
| `--raft-advertise HOST` | the address the OTHERS dial — what a bootstrap or a `--join` writes into the log as this member's address of record. Defaults to `--raft-bind`; required when that is `0.0.0.0`, which is where to listen, not an address anyone can call |
| `--peer ID@HOST:PORT` | another member and where to reach IT; repeat once per member |
| `--join HOST:PORT` | ask a RUNNING cluster to admit this node, knowing only a seed address; repeat for more seeds. Use **instead of** `--peer` |
| `--snapshot-entries N` | applied entries between local snapshots, which bound the log (default 8192; 0 never compacts) |
| `--election-timeout MIN[:MAX]` | milliseconds without hearing from the leader before standing against it, drawn at random from `[MIN,MAX)` per election (default `150:300`; `MAX` defaults to twice `MIN`) |
| `--heartbeat MS` | the leader's idle interval (default 50). Must be at most half `--election-timeout`'s minimum, or the flag is refused |
| `--max-batch BYTES` | the replication window (default 65536). One AppendEntries is in flight per follower, so catch-up throughput is window/RTT — widen it for members a WAN separates. Refused above half the peer wire's frame cap |
| `--leave ID` | ask that cluster to remove member `ID`, then exit without serving; needs `--join` to say who to ask |
| `--read-threads N\|auto` | threads that answer LONG reads, so one client's scan stops delaying every other client. **Default `auto`** — `min(4, the cpus the machine can spare)` — for any replicated server; `0` is byte-for-byte the serving-thread path this predates. Needs `--raft`; native only. Lowered to the cpus the machine can spare, loudly, and `ping` reports what is actually running |
| `--read-offload-min DOCS` | how many documents a collection must hold before a scanning read of it is worth moving (default 1000). Below it, a read is cheaper answered inline than queued |

**`--order` is a creation parameter, not something a reader has to be
told.** A tree records its own order in its metadata and reads it back
when opened, so files made with one order open correctly under any
other — including by a different implementation that was never told
either. What the flag sets is the order of files this process goes on to
CREATE: a new database in an empty directory, and any collection or
index made later in that process's life. An existing database's files
keep whatever they were made with.

So it is worth passing when a directory is first served, and it is safe
to forget afterwards. `bin/db.js --order N` and a host passing `order` to
`connect()` mean the same thing.

## A cluster

```sh
cd node1 && nisaba-server --port 8097 --raft 1 --raft-port 9001 \
                          --peer 2@127.0.0.1:9002 --peer 3@127.0.0.1:9003
cd node2 && nisaba-server --port 8098 --raft 2 --raft-port 9002 \
                          --peer 1@127.0.0.1:9001 --peer 3@127.0.0.1:9003
cd node3 && nisaba-server --port 8099 --raft 3 --raft-port 9003 \
                          --peer 1@127.0.0.1:9001 --peer 2@127.0.0.1:9002
```

Three directories, three processes, no JavaScript in any of them. They
elect a leader, put every write through a log before applying it, and
survive one of them dying — two of three is still a quorum.

**`./examples/cluster.sh` does all of this and prints what it is doing**
— builds, starts three members, finds the leader, inserts and reads,
shows a follower refusing, kills the leader, joins a fourth member with
`--join` and removes it again, then cleans up. Every line in it is a
command you could type.

**One log for the whole instance**, not one per database: one leader,
one election, one member set, one failover story for the executable. A
log entry carries the database its command is for, and that is the whole
of what replication had to learn — `server/replica.c` and
`server/peers.c` do not know a database has a name.

What that costs, accepted deliberately: one database's write rate is
every database's, and a halt in one halts all of them. Per-database
placement is not available and is not planned — it was a tenancy
requirement, and tenancy is a layer above this repository.

### The clock

The defaults — a `150:300` ms election timeout with a 50 ms heartbeat —
are LAN numbers, and they are a claim about the machines as much as the
network: a vote must reach the disk before it is answered, so an
election round is a round trip *plus* a durable write on every member
that grants. Where that cannot finish inside the timeout there is no
stable leader, however healthy each part is. The symptom is not an
error. It is terms climbing, writes timing out, and everything looking
slow.

Widen both together when that is the environment — a contended CI box, a
noisy network, storage with a long tail:

```sh
nisaba-server --raft 1 --raft-port 9001 --election-timeout 800:1000 --heartbeat 250
```

Three things worth knowing before you do.

**Give every member the same value.** Not the same *draw* — the
randomisation between `MIN` and `MAX` is per-node and is the point, it
is what stops two followers campaigning in step — but the same bounds. A
leader whose heartbeat is not well under the *others'* minimum election
timeout is a leader they depose on a schedule.

**The ratio is checked, and a bad one is refused at startup** rather
than run. `--heartbeat` must be at most half `--election-timeout`'s
minimum: a leader needs more than one chance to be heard inside the
tightest window a follower might draw. This is Raft's own broadcast
time ≪ election timeout, and it is refused where the number is still in
somebody's hand.

**Widening costs failover time.** The election timeout *is* how long a
dead leader goes unnoticed; at `800:1000` a cluster is unavailable for
writes about a second longer per failover than at the default. That is
the trade being made, and it is only worth making when the alternative
is electing continuously.

### The window

The clock decides whether a WAN cluster is *stable*; `--max-batch`
decides whether it can *keep up*. Replication is stop-and-wait — the
leader holds one AppendEntries in flight per follower and sends the
next when the answer lands — so a follower's throughput is the window
divided by the round trip. The default 64 KB never surfaces on a LAN,
where the disk is the slow part. Across a 65 ms link it is a ~1 MB/s
ceiling per follower, and a tenant writing faster than that has a
follower that never catches up. `--max-batch 1048576` moves the
ceiling 16× without changing the protocol; the cost is burstiness on
the wire, and the flag is refused above half the peer wire's own frame
cap so a batch can never become a frame the reader rejects.

Any member can lead, so give every member the same value —
disagreement here is not dangerous the way clock disagreement is, it
just makes throughput depend on who won the last election. Snapshot
*installs* have their own 64 KB stride that this flag does not widen;
for catching up a blank member across a WAN, restoring its directory
from object storage first (the fleet's restore path) beats any
window.

**`--peer` bootstraps; after that the LOG is the member set.** Every
member of a cluster started this way has to be given the same list,
because a member missing from one node's list is a vote that node will
never count. That stops mattering the moment the log carries a `CONFIG`
entry of its own: a member restarted with a stale `--peer` list cannot
overwrite what the cluster agreed, and a member that joined needs no
list at all.

## Growing and shrinking one

```sh
cd node4 && nisaba-server --port 8100 --raft 4 --raft-port 9004 \
                          --join 127.0.0.1:9001 --join 127.0.0.1:9002
```

One address, no ids, no member list. It asks; if that seed is not the
leader it is redirected to the one that is, and the reply comes back
when the leader's `CONFIG` entry has committed and applied — which is
also the moment this node becomes a member. Give more than one seed and
a seed that is down costs one dial rather than the whole attempt.

**It enters as a LEARNER**, whatever it asked for: it replicates and
applies, it does not vote, and it counts for nothing in the quorum until
the leader's own bookkeeping proves its log has caught up. That is not
politeness. A cluster of three that admitted a fourth as a voter
immediately would need a quorum of three, one of them a member with an
empty log that cannot help. Promotion is automatic and is the node's
decision, on match index; nothing on the host side has an opinion about
when.

**A restart needs no `--join` and no `--peer`** — `nisaba-server --raft 4
--raft-port 9004` is enough, because the member's own log says who its
cluster is. Passing `--join` again is harmless: a re-join naming an
identical record is answered with the current set and changes nothing,
which is what makes a retried join safe.

**`--peer` and `--join` together are refused**, rather than resolved by
whichever was typed first. They are two ways to learn the same thing.

```sh
nisaba-server --leave 4 --join 127.0.0.1:9001
```

Removes a member and exits. It is an ordinary client of the cluster —
it needs no directory and serves nothing — so it works equally for a
node decommissioning itself and for an administrator removing one that
is never coming back. The survivors' quorum arithmetic changes with it:
three voters need two, and two voters still need two.

**One change at a time.** A join or leave while another is in flight is
told to ask again, and does. That is a safety rule rather than a
policy — a single-server change is safe precisely because it commits
under the old quorum, which requires that the next one cannot start
until this one has.

**Seeds must be DIRECT addresses.** A load balancer in front of a member
breaks node identity: the answer to a join comes from the node that
parked it, and a redirect names a member rather than a service.

**Only the leader takes a write.** Any other member refuses it with
`code: -63`, its `leaderId`, and — when it knows one — a `leader` record
carrying that member's address. It does not forward: a server holding a
request it cannot promise anything about is worse than a refusal a
client can act on. `src/db-server-client.js` puts both on the thrown
`ServerError`, so following the redirect is one line.

**Only the leader serves a READ, too**, and it serves one only after a
quorum has confirmed it still leads. Every read is linearizable: it sees
everything committed before it was asked, and a client always reads its
own writes without having to think about which member took them.

A follower refuses a read with the same `-63` and the same address it
refuses a write with, because it is behind by at least a round trip and
cannot tell by how much — answering would present staleness as
authority. A leader whose quorum has gone quiet refuses with `-66`,
which is a different problem and a different answer: not "ask somebody
else" but "there may be nobody to ask". Raft does not depose such a
leader, so without the check it would go on answering from a log a newer
leader may already have moved past.

What that costs: a read on a leader waits for one heartbeat round to a
quorum, concurrent reads share it, and `getMore` pays it per batch. A
server without `--raft`, and a `--raft` group of one, pay nothing —
there is nobody to hear from.

**`ping` is what a follower still answers**, and on a replica it says
what the member is: `{ pong, role, leaderId, applied, commit, base,
last }`. It is
how you watch a cluster replicate now that followers do not serve data.
`restoring: true` says a snapshot from the leader is being put in place:
the log has moved to it, `applied` has not, and so is below `base`. The
member still acknowledges entries, votes and answers stale reads from the
state it had; it does not stand for election until the files are in.
Those numbers report and promise nothing — `applied` is that member's
own floor when it was asked, which is precisely the number that may not
be used to serve a read.

**Unless the client waives it.** A read carrying a top-level
`stale: true` is served from the answering member's own applied state,
whatever its role — a follower serves it instead of refusing, a leader
serves it without the barrier round, and a member mid-election keeps
answering through the exact window where linearizable reads wait. The
step-6 refusal is about staleness *presented as authority*; this is
staleness asked for by name, in the request, where the waiver travels
with the read.

What the flag means, precisely: the answer reflects everything this
member has applied, which on a healthy cluster trails the leader by at
most about a heartbeat — and by more when the member is catching up,
with no bound the member can state. The flag changes routing for reads
only —
classification is untouched, so a write carrying it is refused exactly
as before, and it travels per request, never per connection. Cursor
continuations (`getMore`) must carry it too, since the cursor lives on
the member that opened it; `src/db-server-client.js` does this when a
read is given `{ stale: true }` in its options.

What it buys: every member's CPU serves reads instead of one in three,
and a client near a far follower streams documents locally instead of
across the WAN. It is the asynchronous read tier the
[`replicaton-roadmap.md`](replicaton-roadmap.md) step 6 decision
deferred — built inside consensus rather than beside it, because the
followers were already applying the same log.

**And a floor under it, so you can read your own writes.** Eventual
consistency alone is unusable for the commonest shape there is —
write, then read what you wrote — so every finished write on a
replicated server answers with **`at`**, the log index its entries
reached, and a stale read may carry that index back as **`after`**. A
member that has not applied that far **refuses with `-76`** instead of
answering from before it.

```
  → { op: 'insert',  … }                  ← { ok: true, …, at: 118 }
  → { op: 'findOne', …, stale: true, after: 118 }
                                          ← { ok: false, code: -76 }   (this member is behind)
                                          ← { ok: true, found: true, … } (once it is not)
```

So the guarantee is not "the follower is fast" — it is that a flagged
read can never show *less* than the client has already been told,
whichever member answers. `-76` is its own code because the remedy is
neither `-63`'s ("ask the leader") nor `-66`'s ("there may be nobody to
ask"): it is *not yet, here* — another member may already be past that
index, and this one will be within about a heartbeat. Retry anywhere,
including the same member. The leader always satisfies it.

Expect the immediate read after a write to refuse: the leader answers
once a *quorum* holds the entry, and a follower learns the new commit
index on the next AppendEntries. That is the floor doing its job.

`at` rather than `commit`, which `ping` already uses for a different
fact — the answering member's own commit index. Harvesting that as a
floor would push every later read onto the leader on the strength of
having said hello.

`src/db-server-client.js` tracks `at` per connection as
`client.lastCommit` and sends it automatically on that connection's
stale reads, so read-your-writes needs nothing from a caller using one
connection. Spreading reads over *other* connections — a gateway
routing to followers — means carrying the number across: pass it
explicitly as `{ stale: true, after: n }`, and `after: 0` waives the
floor.

**Without `--raft` nothing changes**, including the file layout: a
directory served by a single process today can be joined to a cluster
tomorrow rather than re-created.

**`--stdio` cannot join a cluster** and says so rather than half-working
— there is no poll loop there to serve peers with, and `wasm32-wasip1`
has no `socket()` at all.

The peer wire is `src/raft-transport-tcp.js`'s: a 4-byte little-endian
length, then a binjson `{ t: "req"|"res", id, env|value|error }`, with
`id` the sender's correlation id echoed back. The client port and the
peer port are separate listeners and separate grammars.

`env` (and a reply's `value`) carries the message as **opaque bytes** —
binjson BINARY, not the message spliced in as a nested object. That is
what the other end does: `src/raft.js` hands its transport an
already-encoded message, and the receiving host passes it to
`handleMessage(bytes)` without ever decoding it.

**A member running in Node can sit in this cluster**, and
`test/db.server.test.js` proves it: two C members and one `RaftNode` over
`src/raft-transport-tcp.js`, electing, replicating, and — with one C
member stopped — unable to commit anything without the Node member's
vote and acks. It can JOIN one too, with `joinGroup(transport, null, …)`
from `src/raft-host.js`; the `null` is the group id, because a native
member hosts one group and wraps no `{ group, msg }` envelope around
anything.

What that does and does not show is worth stating. The Node member's
`RaftNode` wraps `RaftCore`, which is the SAME C `raft_node` compiled to
WASM, so this is not two implementations of Raft agreeing; it is one
implementation with two hosts around it, and the only thing that differs
is the transport. Which is exactly where they HAD drifted: C spliced the
message into `env` as a nested object, C-to-C agreed with itself, and no
C-only test could ever have noticed.

## Databases

One connection reaches all of them, and switches between them freely:

```js
const client = await connectServer('127.0.0.1:8097');
const analytics = client.db('analytics');
const billing   = client.db('billing');

await analytics.collection('events').insertOne({ n: 1 });
await billing.collection('invoices').insertOne({ n: 2 });   // same socket
```

`client.db(name)` **sends nothing** — it is a handle, exactly as
`Client.db(name)` is in process (`docs/db-api.md`). What makes that
possible is that the CONNECTION is not stateful about which database:
every request carries a `db` field, so two handles can be held at once
and interleaved. There is no "use" op and there will not be one — a
request whose meaning depends on an earlier request could not be
interleaved with another database's at all.

| Op | |
| --- | --- |
| `{op:'listDatabases'}` | `{ok:true, databases:[...]}` — the subdirectories of the root |
| `{op:'dropDatabase', db}` | `{ok:true, dropped}` — the directory and everything in it; `false` if there was none |

**`dropDatabase` is replicated.** On a `--raft` member it travels the
log as an instance-level entry (`{d, i:'drop'}` — an act *about* a
database, where the ordinary envelope `{d, c}` carries a command *for*
one), so every member removes its own directory at apply, a member that
was down learns the drop from the log it is caught up with, and the
reply is the leader's apply result. A request that was in flight on the
database when the drop committed is answered `code: -71` — its session
was closed by the apply, whatever it wrote is gone with the database
either way, and the refusal is deliberately not retried automatically:
retrying a write would recreate the database the drop just removed.
Change streams that were live on it end with their session; there is no
invalidate event.

**Named is made.** A request naming a database that is not there creates
it, the same way an insert makes a collection: there is nothing to be
gained from a separate act of creation whose only effect is a directory.

**A request naming NO database is refused** (`code: -42`) rather than
falling back to a default — a write landing somewhere nobody named is
worse than a refusal a client can act on. `ping` is the exception, and
the reason it is one: it touches nothing, so a connection can stay warm
before it has opened anything.

**`listDatabases` reports the directories**, not a set proven to hold a
catalog. Proving it would mean opening each one, and a listing that opens
every database it names is a listing nobody can afford to call. Files in
the root — the log, a snapshot generation — are never listed as
databases.

**Bounded, and it says so.** Sixteen databases OPEN at once (not a limit
on how many may exist: one nobody has asked for costs a directory), with
`code: -65` when a request would need a seventeenth.

Cursor and change-stream ids are minted from one counter for the whole
process, so an id from one database is never an id in another.

## Clients

`bin/db.js --server <host:port>` drives it with the same commands it uses
locally — see [`bin/db.md`](../bin/db.md).

`@mdy-docs/nisaba-db/server-client` is the JavaScript client
(`src/db-server-client.js`): a socket, the pure-JS binjson codec, and
nothing else. No WASM module, no `ready()`, no storage provider.

```js
import { connectServer } from '@mdy-docs/nisaba-db/server-client';

// Pings every 20s so the server's idle timeout does not take the slot
// back; `{ keepAliveMs: 0 }` turns that off. The timer is unref'd, so a
// script that connects, asks and finishes still exits on its own.
const db = await connectServer('127.0.0.1:8097');
const users = db.collection('users');
await users.insertOne({ name: 'Ada', team: 'core' });   // _id minted here
console.log(await users.find({ team: 'core' }).toArray());

// A large result, paged: one batch per round trip, and the cursor closes
// itself on the last one. `break` mid-scan closes it rather than leaving
// it held.
for await (const doc of users.find({}, { batchSize: 500 })) {
  process.stdout.write(doc.name + '\n');
}

await db.close();
```

## The wire

**Framing is the format's own.** A binjson value carries its total size in
its header, so a reader takes the header, asks `bj_value_size` how long
the value is, and reads the rest. There is no length prefix to disagree
about and no framing version.

A frame that cannot be *measured* ends the connection rather than
producing an error response: a reader that has lost the frame boundary
cannot resynchronise, and answering would be pretending it had. Every
other refusal is a response.

**One request object in, one response object out** — except for change
events, which are the other kind of frame and are described below.
The operations, by what they are about: a collection's documents, its
schema, a cursor, a change stream, the instance (`listCollections`,
`listDatabases`, `dropDatabase`, `ping`), and the snapshot store
(`snapshot`, `latestSnapshot`, `readSnapshotFile`). The table is the
authority; a count here would be one edit behind it.

| Request | Response |
| --- | --- |
| `{op:'ping'}` | `{ok:true, pong:true}`, and on a `--raft` member also `{role, leaderId, applied, commit}` |
| `{op:'listCollections'}` | `{ok:true, collections:[...]}` |
| `{op:'find', coll, filter, opts:{sort,projection,skip,limit,batchSize}}` | `{ok:true, docs:[...]}`, or with `batchSize`: `{ok:true, docs:[...], cursor}` |
| `{op:'getMore', cursor, opts:{batchSize}}` | `{ok:true, docs:[...], cursor}` |
| `{op:'closeCursor', cursor}` | `{ok:true, closed:true}` |
| `{op:'findOne', coll, filter}` | `{ok:true, found, doc}` |
| `{op:'count', coll, filter}` | `{ok:true, n}` |
| `{op:'distinct', coll, field, filter}` | `{ok:true, values:[...]}` |
| `{op:'aggregate', coll, stages:[...]}` | `{ok:true, docs:[...]}` |
| `{op:'findByIndex', coll, index, values:[...]}` | `{ok:true, docs:[...]}` |
| `{op:'pruneExpired', coll, now}` | `{ok:true, deletedCount}` |
| `{op:'watch', coll, from?}` | `{ok:true, stream, index?}` |
| `{op:'closeStream', stream}` | `{ok:true, closed:true}` |
| `{op:'explain', coll, filter}` | `{ok:true, plan:{source, index}}` |
| `{op:'insert', coll, doc, id}` | `{ok:true, result}` |
| `{op:'insertMany', coll, docs:[...], ordered}` | `{ok:true, result, attempted, upserted, errors}` |
| `{op:'bulkWrite', coll, writes:[...], ordered, now}` | `{ok:true, result, attempted, upserted, errors}` |
| `{op:'update'\|'updateMany', coll, filter, update, upsert, id, now}` | `{ok:true, result}` |
| `{op:'replace', coll, filter, doc, upsert, id}` | `{ok:true, result}` |
| `{op:'findOneAndUpdate'\|'findOneAndReplace', coll, filter, update\|doc, upsert, id, now, returnNew}` | `{ok:true, found, doc}` |
| `{op:'findOneAndDelete', coll, filter}` | `{ok:true, found, doc}` |
| `{op:'delete'\|'deleteMany', coll, filter}` | `{ok:true, result}` |
| `{op:'createCollection', coll}` | `{ok:true, created}` |
| `{op:'dropCollection', coll}` | `{ok:true, dropped}` |
| `{op:'createIndex', coll, keys, options}` | `{ok:true, name}` |
| `{op:'dropIndex', coll, index}` | `{ok:true, dropped:true}` |
| `{op:'listIndexes', coll}` | `{ok:true, indexes:[...]}` |
| `{op:'compact', coll}` | `{ok:true, result:{generation, bytesBefore, bytesAfter, bytesFreed}}` |
| `{op:'compact', minBytes, factor, skipBusy}` (no `coll`) | `{ok:true, result:{[coll]: stats\|null}}` |
| `{op:'snapshot'}` | `{ok:true, snapshot:{gen, lastIncludedIndex, lastIncludedTerm, config, files}}` — take a generation NOW |
| `{op:'latestSnapshot'}` | same shape — the committed generation's manifest |
| `{op:'readSnapshotFile', gen, role, offset?}` | `{ok:true, data, eof, size}` — one ≤ 4 MB chunk of one generation file |
| `{op:'transferLeadership', to}` | `{ok:true}` — once leadership has actually LEFT this member |

The three snapshot ops (docs/s3-backup.md) are **per-member** — a
follower answers them, because its committed generation is a true
prefix of history and a backup read from it offloads the leader. They
are refused with `-72` by a server running without a log (snapshots
exist to compact one), and with `-73` when no generation has been
committed yet or the one named has been superseded and pruned — the
caller re-asks `latestSnapshot` and restarts. Everything served is the
committed generation, which is immutable: no quiesce, no lock, no pin.

`transferLeadership` is the section 3.10 flow, leader-only: the leader
brings `to` fully up to date, tells it to stand NOW (TimeoutNow — a
real election that skips pre-vote, because leader stickiness exists
precisely to block challengers while this still-live leader is heard
from), and answers once leadership has actually left. While the
transfer is in the air, new reads and writes are refused `-63` with the
TARGET as the leader hint — rerouting clients land where leadership is
headed. Transfer to the member itself is `{ok:true}` immediately; a
server with no log refuses `-74` (it is its own leader); an unknown or
non-voting target is refused (a learner cannot win the election this
triggers); and if leadership has not moved within 2× the max election
timeout the answer is `-75` — this member still leads, the fence is
lifted, and a retry is safe. It is the zero-data-copy drain: the target
already holds the log, so moving leadership moves no data.

`result` is `{acknowledged, matchedCount, modifiedCount, deletedCount,
insertedCount, upsertedId}` for a single write, and
`{acknowledged, insertedCount, matchedCount, modifiedCount, deletedCount,
upsertedCount}` for a list of them. An upsert is counted once, as an
upsert: it is *applied* as an insert, and only the plan still knows which
it was.

**A list of writes is one round trip, and one loop — the server's.**
`insertMany` and `bulkWrite` are not the same operation. One list holds
documents and goes through a single `DC_WREQ_INSERT_MANY` plan; the other
holds writes of six different kinds, each planned and applied on its own.
What they share is how they can go wrong, so they answer in the same
shape:

```js
{ ok: true,
  result:    { acknowledged, insertedCount, matchedCount, modifiedCount,
               deletedCount, upsertedCount },
  attempted: 2,                                  // how many of the list ran
  upserted:  [ {index, id} ] | null,
  errors:    [ {index, code, msg} ] | null }
```

**A failed member is a result, not a refusal**, which is what makes
`ordered` mean anything: `false` attempts every member regardless of
earlier failures, `true` stops at the first. `attempted` is the one fact
a client cannot derive — with `ordered:true` "never tried" and "tried and
succeeded" are different answers — and everything attempted but not named
in `errors` succeeded. Inserted ids are absent and upserted ids are
present because an insert's id was chosen by whoever asked, while an
upsert's was resolved here.

In a host that shares a process with the engine, that loop is JavaScript's
(`engine/include/db_bulk.h` says why, and it stays true there). Over a
socket the same loop would be N round trips — and a client with no engine
in it has no `dc_bulk_parse` to check a list of operations with. So the
list goes over whole and C runs it.

**The grammar is checked before any of the list runs.** Which operation
names exist and which fields each one needs is `dc_bulk_parse`'s
(`db_bulk.h`), and so are the wire's own rules — that a write which might
need an `_id` was given one, and that one which dates a field was given a
clock reading. A malformed list is refused entirely, with
`index` naming the operation that was wrong — the one refusal that names
a position, because a list of operations has positions. That ordering is
not tidiness: an unordered run is supposed to attempt every operation,
which it cannot do if operation seven is malformed in a way that only
surfaces once one through six have already landed.

A `bulkWrite` that inserts makes a missing collection, exactly as an
`insert` does; a `bulkWrite` of nothing but deletes and updates does not,
exactly as a `find` does not.

**Cursors page a scan, not a result.** `batchSize` on a find opens a
cursor: one batch comes back with an id, `getMore` asks for the next, and
`cursor` comes back **null** on the last batch — so a drained cursor
needs no `closeCursor` and costs no round trip to discover it is finished.
What the server holds between calls is a *position in a B+ tree scan*
(`dc_cursor_open`), not a materialised result, which is the difference
between paging a million documents and being sent a million documents.

A cursor belongs to the connection that opened it: another connection
asking for it gets `-46`, the same answer as for an id that never
existed, because telling those apart would tell a client about somebody
else's cursors. Cursors are released when drained, closed, when their
connection ends (however it ends), or when the server closes.

**A cursor is a snapshot**, which most databases will not give you for
free. It pins the root of the B+ tree it scans and walks nodes that
mutations never overwrite, so writes from other connections during a
scan are simply not seen, and every document is returned exactly once —
no missed documents, no duplicates, no read concern to ask for. MongoDB
makes no such promise without a snapshot read concern or a transaction:
a document can be missed or returned twice if a concurrent update moves
it in the index being walked.

The one operation that can break it is **compaction**, which rebuilds a
collection into fresh files and deletes the old ones. That is refused
while any cursor is open over a tree it would rebuild
(`DC_ERR_CURSORS_OPEN`, -49, before anything is written) — enforced in
`dc_compact_execute` rather than left to callers, because a cursor can
now outlive the request that made it.

**A pipeline runs whole, in C.** `aggregate` hands `dc_aggregate` the
stages and hands back what it produced — including the decision to push a
*leading* `$match` into the underlying scan, so the planner and any index
serve it. That decision lives with the planner it feeds
(`engine/include/db_agg.h`), not in a client, and the subset itself
(`$match`, `$sort`, `$skip`, `$limit`, `$project`, `$group`, `$count`) is
named in exactly one place.

It answers in **one frame and opens no cursor**: `$sort` and `$group` need
every match before the first result exists, so there is no scan left to
resume — the same reason a sorted find cannot be batched. A stage the
subset does not have is refused with `index` naming its position, and the
client quotes what was at that position, because C does not format
messages around user data.

**The find-one-and-\* family answers with the document, not a count.**
`updateOne` says how many documents changed, not which, so reading one
back otherwise means a second query with a gap in the middle. These
return the document itself — `returnNew` picks the image (`before` is the
default, as in the driver), and `null` means nothing matched.

Neither image costs a query. The **before** image is the one the planner
already read to resolve its target (`dc_wal_plan_preimage`, whose comment
names these three methods); the **after** image is a read back by the id
the plan resolved, which is a `bpt_search` rather than a scan. A delete
has only one image — the document is gone — so `returnNew` is not an
error there, it is the same question.

An upsert asked for `before` answers `null`: no prior state exists to
show. MongoDB answers the same way.

**No `sort`**, which is the one substantive gap against MongoDB, where
`findOneAndUpdate(filter, update, {sort})` is the atomic work-queue
primitive — claim the highest-priority match. Without it you claim
whichever document the scan reaches first. The in-process API has no
`sort` either, and a wire that sorted while the local API did not would
be a worse divergence than the shared gap; adding it means teaching the
planner to order matches before picking one, which is not plumbing.

**A frame is an answer or an event.** Every frame used to be an answer,
in request order — which is why there are no request ids on this wire and
none are needed. `watch` adds the other kind: a frame the server sends
because *somebody else* wrote something.

```
  client                                    server
    │  {op:'watch', coll:'notes'}   ──────▶ │  this connection is watching
    │ ◀──────  {ok:true, stream:7}          │
    │  {op:'count', coll:'notes'}   ──────▶ │
    │ ◀──────  {ok:true, n:3}               │
    │                                       │  ← another client inserts
    │ ◀──────  {stream:7, event:{…}}        │  pushed, unasked
    │  {op:'closeStream', stream:7} ──────▶ │
    │ ◀──────  {ok:true, closed:true}       │
```

They are told apart by **shape**: an answer carries `ok`, an event
carries `stream`. A client that never watches never sees one, so the old
sentence still holds for it word for word. The event is the object an
in-process watcher gets, `ns` and all:

```js
{ ns: { coll: 'notes' }, operationType: 'insert' | 'update' | 'replace' | 'delete',
  documentKey: { _id }, index: 12,              // only on a replicated server
  fullDocument: {...} }                         // absent on a delete
```

**On a replicated server the stream is RESUMABLE, and the log index is
the token.** Every event carries `index` — the log index its command
committed at — and `{op:'watch', coll, from: N}` replays every entry
after `N` into the new stream before any live event: everything after
the token, exactly once, in order. The reply's own `index` is the replay
ceiling — where "live" begins — so a consumer holds a resume point
before its first event too. Three refusals, each its own code, because
the remedies differ: `-67` this server keeps no log (unreplicated —
resume is a property of the log, not the stream machinery), `-68` the
index was compacted away (watch afresh and re-read; a gap is never
bridged in silence), `-69` the index is ahead of this member's log.

What replay cannot reproduce is stated rather than discovered: the log
records commands, not outcomes, so a replayed update or delete appears
even if it matched nothing by apply time, and a replayed update's
`fullDocument` is the document as it *now* stands (or absent if gone) —
the same "current image" contract MongoDB's `updateLookup` makes.

**The events cost the engine nothing new.** A logged command already
names the one document it touched — the planner expanded `updateMany`
into one command per matched document before any of it ran — so an event
is built from the command and its result, which is the derivation every
other host of this library makes. The one read it cannot avoid is an
update's post-image: an update names its *changes*, not its outcome. That
read is a `bpt_search` by `_id`, and it happens only while somebody is
watching.

**A stream is a cursor's twin**: a bounded table (`DBS_MAX_STREAMS`), an
owner, and a death with its connection. Its opposite in one respect — a
cursor is pulled and a stream is pushed — which is where the two bounds
come from:

- The **session** holds at most `DBS_STREAM_EVENTS` (256) events or
  `DBS_STREAM_BYTES` (1 MB) per stream. Past that the stream *overflows*:
  it stops collecting, sends `{stream, overflow: true, index: N}` once —
  after delivering everything it had queued — and closes. `index` is the
  last log index actually delivered, present only when a log minted one;
  with it the overflow is a **page boundary** rather than a loss: resume
  with `from: N` and nothing is missed, which is also how a replay
  longer than one queue pages itself out. Without a log the old remedy
  stands: re-watch and re-read current state. A flag rather than a
  count, deliberately — once a stream overflows, nothing more is built
  for it, so any count would mean "however many happened before the
  transport next looked".
- The **transport** stops handing a connection events once it is holding
  `OUT_HIGH_WATER` (64 KB) of unsent bytes. Without that the backlog
  would simply move into a buffer nothing counts, and a consumer that
  stopped reading would cost the server memory instead of costing itself
  its stream.
- And the transport never sends an event past a **deferred answer**: on
  a replicated server a watch's reply is held for the read barrier, and
  that reply is the one carrying the stream id — an event delivered
  ahead of it would name a stream the client has not been told exists.
  Events queue in the session until the answer flows, then follow it.

**`--stdio` delivers events too, but only behind an answer.** That
transport is one client by construction and has no poll loop — the only
thing that ever happens is a request — so an event goes out immediately
after the answer to whatever produced it, and a watcher that wants one
promptly sends `ping`. The alternative would be a reader thread, and
`server/main.c` has neither threads nor the wish for any.

**And the loop does not sleep while a frame is owed.** Everything else
here becomes deliverable because a socket did something, which is what
`poll` waits for; an event becomes deliverable because *another* client
wrote, and the connection it is owed to may be silent, backed up, or
both. `dbs_stream_pending` is what the loop asks before blocking — added
after an overflow notice sat undelivered until an unrelated request
happened to wake the loop.

**`compact` with no collection named is the sweep**, and it lives here
rather than in a client loop because of its three options — two of which
read state a client cannot see:

| | |
| --- | --- |
| `minBytes` | a file set smaller than this is not worth rewriting |
| `factor` | nor is one that has not grown to `factor` times its size *right after its last compaction* — a number the catalog records at the flip (`compactedBytes`), so the heuristic reads a fact rather than estimating one |
| `skipBusy` | a collection someone is scanning is skipped (`null`) rather than refused |

With none of them it is unconditional, exactly like asking for each
collection in turn. `skipBusy` is the difference between a sweep and a
request that named one collection: an unattended sweep wants that
collection's turn to come round on the next pass, while a caller who
named it wants the `-49`.

**`pruneExpired` is a sweep somebody asks for, not a background
thread.** The engine runs no timers, so *when* to expire stays with
whoever is driving — and `now` travels with the request, for the third
time and the same reason as `_id` and `$currentDate`. Which indexes
expire what, and the cutoff arithmetic, are `db_ttl.h`'s and the
session's; the deleting goes through the same plan/apply path as any
other write, so a swept document is one a log could have carried. A
collection with no TTL index is owed nothing, which is `0` rather than a
refusal.

**`findByIndex` names its index instead of describing what it wants** —
an O(log n + k) range scan of that index with no planner in the way,
which is the escape hatch for a query the equality planner is too
conservative to serve.

There are three ways to ask it wrongly, and they were one `BJ_ERR_STATE`
between them until this went on a wire: no index of that name (`-57`),
the wrong *kind* of index (`-58` — a text or geo index answers a
different question and has no equality tree to scan), and the wrong
number of values (`-59` — one per indexed field, in the index's order).
"-2, builder state error" is not something a client on the far end of a
socket can act on. The in-process host used to avoid two of the three by
checking them itself, against its own copy of the index list; the
collection is what holds the indexes, so the collection answers now, and
that copy is gone.

**`explain` answers without executing.** It reports which source the
dispatch *would* use for a filter — `scan`, `ids`, `equality`, `text`,
`geo`, with the serving index named for the last three — by consulting
the very planners the queries consult, so the report cannot drift from
what a query would really do.

The plan's *name* is C's too (`dc_explain_source`). It was a JavaScript
array until this wire needed one, and two hosts spelling one plan
differently is a fact with two owners; changing `equality` in C now fails
tests in the in-process suite, the coordinator suite and this one.

**A sorted find cannot be batched** (`-48`). An arbitrary sort needs
every match before the first ordered result exists — the reason
`dc_cursor_open` has no sort parameter, and the reason the in-process
cursor refuses `next()` on a sorted find too. One rule, said once by each
layer, rather than a server that quietly materialises everything and
calls it a cursor. Ask without `batchSize`, or without `sort`.

**A refusal is a response.** Anything the request gets wrong — an unknown
op, a missing field, no such collection, a duplicate key — comes back as
`{ok:false, code, msg}` where `code` is a `DC_ERR_*` and `msg` is
`dc_strerror`'s text, the same sentence a native caller would get. The
connection survives it.

Two refusals are about the transport rather than a request, and both are
sent to a connection that is then closed: `code: -44` to one that arrived
when all `--max-clients` slots were taken, and `code: -45` to one whose
slot is being taken back after `--idle-timeout`. Both are in the same
shape as every other refusal, so a client reads them with the code it
already has — and both say what happened, rather than leaving a client to
infer it from a socket that closed.

**`listCollections` names no collection**, which is the question you ask
when you do not know what is there. The catalog's keys *are* the
collection names — there is no list kept beside them to fall out of step
— minus the format stamp, a reserved key no collection can be called.

**It can build a database, not just serve one.** Point the server at an
empty directory and it writes the catalog (and the format stamp) at
startup; `createCollection` makes a collection, and an `insert` into a
name that does not exist makes one too — the way it does in every other
host of this library, and in the database this is shaped after. A *read*
of a name that does not exist is refused (`-37`) rather than answered out
of a collection created on the reader's behalf: at that point it is far
more likely to be a typo than an intention.

`createIndex` plans the index — kind, name, files, all three decided by
`db_catalog.h`, as they are for every host — creates exactly those files,
**backfills it against every document already there**, and records the
definition in the catalog entry. A failed build (a missing field, an
unindexable value, a duplicate on a `unique` index) leaves the collection
without the index and the catalog untouched.

**Compaction is a request like any other.** `compact` rewrites a
collection's whole file set without its append-only history and adopts
the result — plan, stream, flip, reopen, delete — in one call
([`compaction.md`](compaction.md)). The browser needs an awaited
pre-open pass between the plan and the execute because OPFS opens are
promises; here `ns->open` really opens, so the two calls sit next to each
other with nothing between them. That difference, and only that
difference, is what the plan/execute split buys.

The session reopens the new generation for itself, so the next request is
answered from it without anyone reconnecting, and the old files are
deleted after the flip. Refused with `-49` while any cursor — anyone's —
is scanning that collection.

**Ids stay with the caller, and so does the clock.** `id` supplies the id
a write needs if it *turns out* to need one — an upsert that matched
nothing, which is the only write whose need for an id cannot be known
until it has run. Generating one needs a clock, which
`engine/include/db.h` keeps out of the engine deliberately, so a write that
needed an id and was not given one is refused rather than given an id
invented in C.

Since format 2 that field carries any id the format can key — an
ObjectId, a string, a finite number or a Date (`docs/db-api.md`) — not
the twelve fixed bytes of format 1. A client whose documents are keyed by
strings sends a string here, and one that mints its own default sends the
ObjectId it minted. (A 12-byte *binary* is still accepted and read as an
ObjectId, for a codec with no ObjectId type of its own.)

An **insert** is not one of those writes: its document carries its own
`_id`, exactly as every member of an `insertMany` list must, and `id` is
not a second place to put it — two places for one fact would need a
precedence rule between them. `{op:'insert', doc:{name:'Ada'}, id:…}` is
`-42`, "Request is missing a field its op requires". (Until recently it
was `-2`, "builder state error": the refusal was right and the sentence
was about a builder.)

`now` is the same bargain: milliseconds, for an update carrying
`$currentDate`. That is not an operator the engine knows —
`upd_apply`'s table has no entry for it — because a host is supposed to
rewrite it into a concrete `$set` *before* proposing, so that what gets
written down is a date rather than a rule that would read a different
clock on replay (`db_wal.h`). This server is a host too, so it does that
rewrite, with `upd_resolve_current_date` (which also owns the rule that a
field cannot be both `$set` and dated) and with the caller's
milliseconds. An update that needed them and was not given them is
refused. A `bulkWrite` carries one reading for the whole list, so two
members dating the same field cannot disagree about when it was.

The date is therefore the *client's* clock, not the server's — the same
clock already embedded in every ObjectId this client mints. A deployment
that needs the database's own notion of now wants a gateway that stamps
it, not a clock inside the engine.

**Nothing is re-encoded on the way through.** Filters, documents and
updates are handed to the engine as the bytes they arrived as, and
results leave as the bytes the engine produced. Writes go through
`dc_wal_plan_build` + `dc_wal_apply` — the same path a replicated write
takes — so every mutation this serves is one a log could have carried.

**Including the DDL three.** `createIndex`, `dropIndex` and
`dropCollection` are planned into commands and applied through
`dbs_apply`, exactly as a write is. They used to call `dbs_*` directly,
which left a follower nothing to be sent —
[`docs/replicaton-roadmap.md`](replicaton-roadmap.md) step 4 names it:
"the single-node *unlogged DDL is safe* argument dies with the first
follower." There is no log here yet, so the command is built and applied
in the same breath; when there is one, the change is to propose it
instead, in one place.

`createCollection` is the exception and has no command, because an
insert makes a collection implicitly and *that* is logged. What does not
travel is a collection that was named and never written to, which
carries nothing.

**`dbs_apply` performs a committed command of any kind.** `dc_wal_apply`
drives the four document ops and refuses the DDL three
(`DC_ERR_WAL_NOT_APPLIABLE`), because they make and unmake *files* —
whoever owns the namespace has to do that, and in C that is
`db_session.c`. So the session applies DDL itself and hands documents
down, which is what makes a C process able to be a replica: until now it
needed a JavaScript host for exactly three opcodes.

A deterministic failure comes back as its code rather than being
swallowed: a re-applied `createIndex` finds the index already there
(`-56`), a re-applied `dropIndex` finds it gone (`-57`). Both are what
convergence looks like from inside an apply loop, so both are now
`dc_is_deterministic` — an answer, not a halt. `-37` ("no such
collection") deliberately is not: that is either a log this replica
cannot apply or a state that has drifted, and the ambiguity resolves
toward stopping.

Everything the server decides lives behind one function,
`dbs_handle(dbs*, req, req_len, dbuf *out)` (`engine/include/db_session.h`),
which is why the protocol is tested in `test/native/main.c` over buffers
with no socket and no port.

## Long reads, on threads of their own

`--read-threads N` is the one thing that runs anywhere but the serving
thread, and it exists because of a measurement. A solo native member
holding 50,000 documents, eight connections doing `_id` point lookups:
52,389 reads in three seconds, median 0.37 ms. Add **one** connection
running an unindexed `countDocuments` and the same eight got 1,992 —
**four percent** — at a median of 11.57 ms, which is one scan exactly.
Every small read was waiting behind a whole large one.

So this is a **latency-isolation** feature first. With reader threads the
same eight held 91–101% of their idle throughput at a median of 0.35 ms.

**Cost, not op, decides.** The router asks `dc_explain` — which consults
the same planners the queries run, so it cannot drift into a second
opinion about index selection — and moves a read only when it is a `find`
without `batchSize`, a `count`, a `distinct` or a `findOne`-free bare op
**and** the plan is a full scan **and** the collection holds more than
`--read-offload-min` documents. A `{_id}` lookup costs 0.37 ms and stays
inline: moving it would cost a queue hop and, because one deferred answer
is allowed per connection, would turn a freely pipelining connection into
a one-at-a-time one. Equality, text and geo plans stay inline too — an
equality index's cost depends on how many entries match, which is not
knowable up front, and geo cannot have a read view at all. `ping` reports
what the router decided: `longReads`, `shortReads`, `movedReads`.

**A worker touches a read view and nothing else.** `dc_collection_snapshot`
pins a collection at one instant and opens no file; every offloaded read
gets its own, so two workers share no tree, no read buffer and no builder.
The one process-global a read can reach is regex-engine's compiler, whose
own `docs/ARCHITECTURE.md` says a multi-threaded embedder must serialize
compilation — `engine/src/regex.c` does, around its single `regex_compile`
call. Matching stays outside the lock.

**Unmaking a file waits for the readers.** A view shares the live handles'
ios, so it stays valid exactly as long as its files are only appended to.
Anything that truncates or replaces one — `dropCollection`, `dropDatabase`,
`compact`, index DDL, adopting an install — drains the pool to idle first,
delivering those answers rather than discarding them. Ordinary appends
proceed with reads in flight. Note that `bpt_pinned` does *not* cover
this: it counts open cursors, and a snapshot does not register with the
live tree, so the drain is the mechanism rather than a backstop. `ping`
reports `drainWaits` and `drainedReads`, which is how the tests assert the
barrier was reached instead of racing for it.

**More than one worker also scales scans**, which is the only reason N was
chosen over one. Four connections all scanning 50,000 documents, by worker
count, on six cores:

| workers | 1 scanner | 2 | 4 | 8 |
|---|---|---|---|---|
| 0 | 87.0 | 89.6 | 89.4 | 89.1 |
| 1 | 86.7 | 89.5 | 90.1 | 89.6 |
| 2 | 87.1 | 167.9 | 172.6 | 173.5 |
| 4 | 87.4 | 168.5 | **306.1** | 331.4 |
| 8 | 85.5 | 153.2 | 310.4 | **396.6** |

Scans/s. One scanner never scales, whatever the worker count, because one
scan is one thread's work. Scaling tops out near the **core** count rather
than the worker count — 4.4× at eight workers on six cores — and eight
were slightly *worse* than four at one and two scanners, which is why
`--read-threads` is lowered to `cpus - 2` (and to at least one, because
isolation is the point at any core count). A `$regex` filter scaled
identically, so serializing compilation costs nothing measurable: a
compile is microseconds against a scan of hundreds of milliseconds.

A second run through `test/bench-server.js` reproduced it (445.7 at eight
workers and eight scanners) with one caution the table above rounds away:
**one** worker with eight scanners can come out slightly *below* none —
78.9 against 91.7 — because eight scans queue through a single worker and
each pays the hop as well. One worker buys isolation, not throughput.

**Isolation is not paid for out of scan throughput, at the size it was
measured at.** The same run, 8 sockets of `_id` reads with one client
scanning 50,000 documents: 4% of idle throughput held with no workers,
100–104% with any, and the scanner's own rate 87.0 → 83.7–87.0, which is
noise. On a *short* scan the trade is real and worth knowing — at 8,000
documents, one worker took the point reads from 26% to 102% and the
scanner from 609 scans/s to 462, because the serving thread it had been
starving is now busy answering them. Both axes are in
`test/bench-server.js` so the trade stays visible rather than argued.

**A worker costs about 2.3 MB resident**, measured under a fresh `$regex`
on every read (the worst shape here): eight workers took a server from 7.0
to 25.8 MB. It is churn retained by a per-thread allocator, not the
~19.5 KB compiled-pattern cache — a worker running plain scans costs
~0.06 MB, and one repeating a single pattern ~0.3 MB. It plateaus: 26.1 MB
to 28.5 over 36,000 compiles, flat from 45 s on. Both halves of that — the
per-worker bound and the ceiling — are asserted, because a per-worker cost
without a ceiling is a leak that every other test here would pass.

**On by default, and this is what that took.** `auto` — `min(4, cpus - 2)`,
one worker at minimum on a machine too small to spare two — for any
replicated server that does not say otherwise. Off was the right default
while the path was new; it is the wrong one once the path is proven, because
shipping a fix off means nobody gets the fix, and this one is worth 4% → 100%
of idle throughput for every client sharing a process with a scan.

The gate was stated before the work started, and met after it: **four
consecutive hours of sanitized soaking** — two under ThreadSanitizer, two
under AddressSanitizer and LeakSanitizer, an hour each — with drops,
compaction, index churn and snapshot installs interleaved, a member killed
every four seconds, and **half of those kills taking the leader**. Across
them: **8.3 million reads answered on worker threads**, every one compiling a
fresh `$regex`; 710,104 writes; 10,970 compacts and 2,239 drops; 1,360
snapshot installs adopted, **658 of which had to drain a worker out of a read
view**; 31,168 drain events in total. No violation, no sanitizer report, no
halt. The drain is the correctness argument for this whole design and
`bpt_pinned` does not cover views, so there is nothing behind it — 658
install drains and 31,168 total is the number that made a default
defensible.

`--read-threads 0` remains byte-for-byte the old path, which is what keeps
the serial engine a property that can be handed back. It is also what two
tests now state explicitly rather than rely on: the day this default flipped,
a test named *"asks nothing at all when no reader threads were asked for"*
and one reproducing a sweep bug through a long inline scan were both testing
the opposite of what they said.

## Long writes, and the thread they now run on

The reader-thread section above ends with the case it deliberately left
open: a long **write**. It cannot move to a *reader* worker, because a
read view is only valid while its files are append-only and a write is
exactly what breaks that — so for most of this server's life a write was
the serving thread's own work. This section is the history of what that
cost, the two structural fixes that came first (waves, and the staged
index build), and the writer thread that finally moved the applies off
the loop. The history is kept because the table below is what the writer
thread is judged against.

**The measurement, at 20,000 documents** (`bench-server.js`'s WRITE
INTERFERENCE axis; eight sockets of `_id` reads, with and without one
client writing). Two epochs of it, because the first fault it found was
fixed and the table is the baseline the write-isolation milestone is
judged against:

*Before waves* — `updateMany` was **refused outright** (`-70`: the round
planned more entries than the await table holds), and `createIndex` held
the loop whole: reads at 44/s of 19,476 idle (0.2%), 718 ms per build.

*The baseline as of the waves* (one fsync per wave, one wave per tick;
reader threads make no difference here, as predicted — a point read is
inline either way):

| the write | reads/s idle | while writing | held | read p50/p99 (ms) | the write itself |
|---|---|---|---|---|---|
| — (idle) | 19,145 | — | — | 0.34 / 1.31 | — |
| `updateMany({}, …)` | 19,145 | 417 | 2% | 8.4 / 470 | 3.06 s per round |
| `createIndex` | 19,145 | 35 | 0.2% | 4.4 / 723 | 716 ms per build |
| `snapshot_take` | — | — | — | worst single read **927 ms** | 927 ms hold |

A `getMore` cursor paging beside the point reads tracks them during
`updateMany` (p50 8.3 ms) and is **killed** by each `createIndex` round's
`dropIndex` (`-46`, the stale-cursor refusal — the DDL-kills-cursors
contract, *cursors vs DDL* in `db.server.test.js`; it used to be a
use-after-free, found by this very lane). `snapshot_take`'s hold equals
its duration exactly: 927 ms copying files, worst read 927 ms.

Two different faults originally, and the first was not a latency problem
at all.

**`updateMany` plans one command per matched document**, and a round
bigger than the node's await table (`RN_MAX_AWAIT`, 256) was refused
whole: `-70`, nothing applied, "split the list into smaller requests" —
which a client cannot do, because it does not know which documents
matched. So the operation did not work at any real size, on every
replicated deployment.

It goes out in **waves** now (`propose_wave`): at most `REPLICA_WAVE` (64)
commands appended per wave, each wave settling before the next goes out,
one wave per tick. A request may be any size. Three things to know:

- **A wave is appended whole or not at all**, which is the property the
  refusal was protecting — discovering the cap mid-way once left 256 of a
  client's 300 documents landing behind a dropped connection.
- **A round is no longer atomic in the log.** Losing leadership between
  waves leaves the committed waves committed and tells the client the
  write was lost. `updateMany` never had round atomicity anyway (every
  matched document is its own entry), but the window is wider than one
  append now, and a failure mid-round cannot report a count.
- **One fsync per wave, not per entry** (`rn_propose_batch`). Every append
  used to sync — 20,000 documents was 20,000 fsyncs — and the batch form
  keeps the ordering that matters: every append, then one sync, then the
  awaits that make an entry count. It took the same round from 4.5 s to
  3.0 s, and it speeds up every multi-document write, `insertMany`
  included.

The apply pump is bounded too (`REPLICA_APPLY_BUDGET`, 32 entries a pass),
which also bounds a follower catching up after a partition — it used to
apply everything it had been sent in one pass.

**And reads still held only ~2% while a long write ran**, which was not a
loose end so much as arithmetic: the work was the loop thread's own, so
slicing redistributed it rather than removing it. Finer slices buy read
latency and pay in write duration (a wave of 1 was measured and is far
slower, for the same reason). What actually isolates a write is a writer
that is not the serving thread — which needed the live tree handed over
rather than shared, and got its milestone. See *the writer thread*,
below.

**`createIndex` is now built in STAGES** — the paragraph that used to
end this section ("one uninterruptible unit, 718 ms at 20,000
documents, designed nowhere yet") described the problem this fixes. A
replicated equality-index build is one `indexBegin` entry and N
`indexChunk` entries (db_wal.h):

- **begin** creates the files and attaches the index EMPTY and
  `building`: maintained by every write from that entry on (which is
  what makes the backfill finite), invisible to the planner and to
  `findByIndex` (`-79` names why) — a prefix of the truth answers
  wrongly, not slowly. `listIndexes` shows `building: true`, so the
  client that asked can watch it finish.
- **each chunk** advances the backfill by at most `k` documents
  (`--index-chunk`, default 64 — one updateMany wave's worth of apply)
  from a cursor recorded IN THE CATALOG, which commits atomically with
  the catalog's applied index: a replayed chunk is either skipped
  whole (guard) or re-run from the old cursor with every duplicate
  absorbed, because backfill adds are if-absent (the composite key
  ends in the document's own id — presence is one exact search). The
  range is DERIVED, never carried: the cursor at the same log position
  is identical on every replica.
- **the final chunk commits**: the scan exhausts, the staged fields
  come off the definition, the index is live. No separate commit entry.
- **abort is deterministic**: a chunk that discovers the build
  impossible — a genuine duplicate under `unique`, an unindexable
  document under a non-sparse spec — unwinds it (definition dropped,
  files removed) identically on every member and answers the code. A
  write DURING the build that collides with a not-yet-backfilled
  document wins; the build is what pays.
- **the round is driven by the leader's session** (one chunk per trip,
  the bulkWrite pass machinery), and SURVIVES the leader: a member
  that becomes leader scans its catalogs for `building` definitions —
  after its apply pump has caught up to commit, or the scan would miss
  a begin still in the pump — and proposes the remaining chunks
  itself (`resume_builds`). The original client gets write-lost,
  exactly as a mid-round updateMany's would; the index still
  completes, because the log said it would.
- **chunks are append-only** (`dc_wal_wrecks_files`): read views stay
  valid under the whole backfill, and the one path that unmakes files
  (abort) touches files no view can hold — views skip building indexes.
- Text and geo indexes stay monolithic: their structures have no cheap
  absence test, and if-absent adds are what make a chunk re-runnable.
  The unreplicated server does too — no loop to starve, no log.
- The JS hosts apply staged entries through the same C
  (`Collection.indexBegin/indexChunk`, db-wal.js), so a server log
  replays anywhere. A single-copy JS host skips the replay guard
  (convergent — see the code comment) and has NO resumer: a mid-build
  artifact opened there keeps the build parked, maintained and
  invisible, until a server finishes it.

Measured at 20,000 documents (same axis as the table above): the
**716 ms apply is gone** — the worst read during a build fell from
~723 ms to ~28 ms, reads/s during from 35 to ~610, and the whole build
costs ~2.6 s of paced chunks instead of one stall. Read p50 during a
build was then ~12 ms — **identical to read p50 during an updateMany on
the same run**, which is the honest statement of what staging bought:
a build interferes exactly as much as any other long write, no more.
That residual was the loop-side apply itself, and the writer thread
below is what removed it. Staging was its prerequisite, not a rival
design: the writer's whole latency argument is that an entry boundary
comes every few milliseconds, and one 716 ms entry is what used to make
that false.

### The writer thread (`--write-thread`)

Committed entries are applied on a thread of their own — **the pool of
exactly one** (`server/writer.c`, readers.c's queue/wake/reap shape with
one worker and a boundary pause). The ownership split is strict, and it
is the whole design:

- **The loop owns the raft node, the entry log, and every socket.** It
  fetches committed entries (`elog_get` stays loop-side — the log stays
  single-threaded), copies each payload, and hands them over
  (`pump_submit`, at most `REPLICA_WRITER_DEPTH` = 64 in flight — one
  wave's worth). `rn_applied` is called by the loop at **reap**, in log
  order, which is completion order because there is one worker; `applied`
  is the reaped floor, so everything the node is told has its result
  already routed to whoever proposed it.
- **The writer owns `dbi_apply` and nothing else.** One entry at a time,
  in log order. A finished apply queues `(index, rc, result)` and writes
  one byte to a self-pipe in the loop's pollset — a finished apply is
  deliverable work exactly as a finished read is.
- **Barrier entries are the loop's own.** A CONFIG entry mutates the
  node; a destructive command (drop, dropDatabase, index abort's kin)
  unmakes files that read views — and the writer itself — may be inside.
  The submit walk stops at one, lets everything before it apply *and*
  reap, drains the reader pool as it always did, and applies the entry
  inline on the loop. Ordinary document writes — the entire volume of a
  long round — never wait for any of that.
- **The halt is judged on the writer** (`writer.c` says why it cannot
  wait for the reap): an entry that fails non-deterministically parks the
  worker before the next entry can apply over the divergence; the loop
  reaps the failure and halts the member exactly as the inline pump did.
- **Everything else the loop does against live trees runs under the
  boundary pause** (`wr_pause`): planning a write, stepping a session
  round, minting a read view, draining streams, tearing down a client.
  The pause waits out at most ONE entry's apply — bounded because the
  staged build capped the largest entry — and is free when the writer is
  idle. Pauses nest (a teardown inside the event drain is two holders of
  one park).
- **Beginning a snapshot and adopting an install drain fully first**:
  boundary equals files, or replay after a restore would double-count; and
  an instance is never closed with an apply in flight against it. Beginning
  one is all that waits: the copying is a thread's (`server/snapcopy.h`; a
  megabyte a tick on wasm), of each file up to its length at the boundary,
  which nothing written since can touch. 50 MB used to hold the loop for
  350–510 ms, longer than an election timeout, and holds it for 5–10 now.
  The manifest and the log's compaction follow when the copy is down, so the
  log keeps what was applied meanwhile. An install that arrives first
  overtakes it.

**The read floor moved from the commit index to the read's own arrival**,
and that is the latency story. Linearizability requires a read to reflect
every write some client was *acknowledged* for before the read began —
and an acknowledgement is built from the apply's own result, on the
serving thread, so a write acked before a read arrived was applied here
before it arrived. The committed-but-unapplied backlog behind a burst is
a set of writes nobody has been told about yet; a read that reflects none
of them is concurrent with them, which linearizability permits. The one
thing `applied` cannot vouch for is a write a *previous* leader
acknowledged: covered by the term's floor (`lin_floor` — leader
completeness puts every such write at or below the log as this member
took over). A read arriving before the floor is covered — leadership
fresh enough that the term-start entry has not applied yet — is PARKED,
not refused: the tick performs it the moment `applied` reaches the
floor, and its barrier settles through the same two-condition machinery
an offloaded read uses, so a floor that never arrives still ends in the
barrier's own refusal. The quorum barrier — the proof nobody newer is
leading — is unchanged. Stale reads on a catching-up
follower stop waiting for the backlog too, for the plainer reason that
`stale: true` never promised otherwise (`after:` is still honored against
the reaped floor).

**Measured** (the WRITE INTERFERENCE axis; 20,000 documents is the
gate's size, 50,000 agrees): during a full-collection `updateMany`,
eight sockets of point reads went from ~230–390/s (1–2% of idle) to
**4,900/s (26%)**, read p99 from **~600–1,400 ms to ~3 ms**, and read
p50 from 8.7–12.3 ms to **0.79 ms** — which is **1.23× the
like-for-like idle** (the axis pages a cursor lane beside the point
reads while the write runs, and that lane alone costs the point readers
0.33→0.64 ms of p50 with *no* write running, so the bench now measures
idle both ways and judges the write against the matching mix). The
write round itself: +1–3% with no readers — an A/B against
`--write-thread 0` on the same machine — and at parity under load
*while* serving those 4,900 reads/s the inline server starved. During a
staged `createIndex`, read p50 fell from ~12 ms to ~5.7 ms — the residue
there is the loop's per-chunk fsync, not the apply. Idle throughput is
unchanged, and `ping` reports `writeThread` so the config being measured
is never a guess.

**Re-measured on format 2** (scalar `_id`s: variable-length primary keys
and index back-pointers, `docs/format-compatibility.md`), because a key
that is no longer fixed-width is exactly the kind of change that pays
for itself somewhere invisible. It does not: same machine, same 20,000
documents — `updateMany` reads **4,636/s (24% of idle)** at p50 **0.79
ms** / p99 3.23 ms against an idle+cursor p50 of 0.65 ms, which is the
same **1.22×** like-for-like; `createIndex` read p50 **5.81 ms**;
`snapshot_take`'s hold still equals its duration exactly (1061 ms hold,
worst read 1060.7 ms). Idle is 19,232/s.

Two costs found on the way there, both structural and both removed: the
read path used to pump the writer's completions inline (a slice of
reap-and-submit per point read, for freshness the arrival floor never
needed), and the transport paid a boundary pause **every pass** to ask
the stream queues whether they held events — ~9% of the loop's wall time
during a burst, answered now by the event hint (`wr_events`: the worker
notes when an apply fed a stream, the loop notes its own barrier applies
and watch resumes, and the drain pauses only when either is up). The
worker also wakes the loop once per empty→non-empty of its done queue
rather than once per entry, which under a burst was ~7,700 forced
wakeups a second announcing nothing the reap would not discover.

**The soak gate this shipped behind**: four consecutive sanitized hours
of the three-member kill-storm (`test/soak-install.js` — a member killed
every few seconds, a third of the kills taking the leader, installs
forced by `--snapshot-entries 4`), two under TSan and two under ASan on
different seeds, with the full write mix running throughout: 643k
acknowledged writes, 5,183 updateMany rounds, 4.5M stale reads against
all three members, 4,075 staged-index ops, 10k compacts, 2,153 drops,
1,111 installs adopted, 1,990 kill cycles — zero violations, zero
sanitizer reports, and at the end of each run the **survivors agree**:
once applied converges to the shared commit, every collection answers
identically on every member the storm left standing (the epilogue that
asks is part of the soak now, so a diverged member fails loudly instead
of passing by never being asked). Byte-level equivalence of the two
apply paths stays the oracle's half, and both directions of it ran green
on eight seeds.

**`--write-thread 0` keeps the inline pump, byte for byte** — proven, not
asserted: `test/apply-oracle.js --a "--write-thread 0" --b
"--write-thread 1"` replays the same log through both and compares every
data file. The default is ON for a replicated server on a build with
threads; wasm has none and `--stdio` refuses the flag (one client, no
poll loop, nobody to isolate applies from).

One compatibility note, stated here because format-compatibility.md
owns the doctrine: the state an IN-FLIGHT staged build leaves behind
(the two catalog fields, the two log opcodes) needs this build or
newer. An older engine opening a directory mid-build would attach a
half-built index as live and refuse the chunk entries. The window is
the build's own duration; a committed build leaves a definition
byte-identical to one that was never staged. Format v2 formalizes
this.

## Invariants

- **One process per database directory.** The whole answer to concurrent
  writers: wasi-filesystem has no locking to arbitrate them with, so
  there is never more than one. The same rule OPFS enforces in the
  browser and `NodeFSStorageProvider`'s advisory lock enforces in Node.
- **Many connections, one at a time through the engine.** `poll()` over
  the listener and every accepted socket; whichever is ready is served,
  and `dbs_handle` runs to completion for one request before the next is
  looked at. There is one engine and one session, so the database sees the
  same serial stream it saw when there was one connection — what changed
  is who waits for whom. The sockets are non-blocking and a connection
  carries the bytes of a request that has only partly arrived and a
  response that has only partly gone out; a client that stops reading
  delays nobody but itself.
- **Two exceptions, each with a stated boundary.** With `--read-threads`
  (default `auto` on a replicated server) a long scanning read runs on a
  worker thread — against a **read view**, a collection pinned at one
  instant and private to that one read. A worker performs no write, opens
  and closes no file, holds no session, and touches nothing another
  worker or the serving thread can see; the reader drain is what lets a
  file be unmade. And with `--write-thread` (default on, same scope) the
  apply of an ordinary committed entry runs on the **writer thread** —
  one worker, log order, owning `dbi_apply` and nothing else, with every
  loop-side engine touch either behind a full drain or inside the
  boundary pause (*the writer thread*, above). Every answer is still
  assembled, framed and written by the serving thread, so `conn.out` has
  one owner as it always did. Neither says the engine is concurrent:
  nothing mutates a tree while anything else is inside it — the drains
  and the pause are that sentence, enforced. wasm has no threads on
  either target.
- **Bounded, and it says so.** `--max-clients` is a fixed table sized at
  startup, for the reason every other table here is bounded: a server
  that grows one per client has a failure mode nobody tests. Nothing is
  read from a client whose last answer has not gone out, so a pipelining
  client cannot make the server hold an unbounded number of answers for
  it either.
- **A slot has to be earned.** `--idle-timeout` closes a connection that
  has asked nothing for that long. It is aimed at the connection whose
  peer is *gone* — a crashed client, a dropped NAT mapping, a half-open
  socket — all of which look exactly like a quiet one to TCP, and all of
  which would otherwise hold a slot until the process restarts.
  `SO_KEEPALIVE` is not the answer: it defaults to hours, and the knobs
  that shorten it are per-OS and not reliably available through
  wasi-sockets. The timer measures **silence**, not connectedness — it is
  reset by a request and by its answer going out, so a client dribbling
  one byte at a time is closed like any other client that asked nothing.
  A client that wants to stay warm sends `{op:'ping'}`.

  **And silence the server caused does not count.** Two things are exempt,
  for the same reason in two shapes. A connection **owed** an answer is
  never reaped: the pollset stops asking it for `POLLIN` while its answer
  is being worked on, so its clock could not advance however busy the
  server is on its behalf. And time the loop spent *working* — a local
  snapshot streaming every database into a generation, a compact, an index
  backfill, a reader drain, or just a pass on a badly oversubscribed
  machine — is measured and **forgiven to every connection**, because one
  thread inside one long operation reads from no socket at all, and the
  next request of every other client may already be sitting unread in its
  buffer. Without that, a healthy client is told "it asked nothing" when
  it asked and was not heard: reproducible with `--idle-timeout 1` and a
  250,000-document collection, where a member's own snapshot outlasts the
  timeout and disconnects the client that is inserting. Time spent in
  `poll()` is not forgiven — that is where a client *is* heard.
- **A clock is the transport's, not the engine's.** `server/main.c` reads
  `CLOCK_MONOTONIC`; nothing below it learns what time it is, which is
  why an insert's `_id` is still the caller's. Monotonic so that an NTP
  correction cannot take a connection's slot away, and a clock that
  cannot be read *stops* rather than jumping, so nothing times out.

  **And a reading that goes backwards is discarded, not trusted.** Every
  timeout here is an unsigned subtraction of two of these readings, so an
  inversion of a tenth of a second does not read as a small negative — it
  reads as 2^64 milliseconds. That is not theoretical: a soak on a badly
  oversubscribed machine had the idle sweep judge **fifteen busy
  connections silent for 585 million years and close all of them in one
  pass**, and the same mechanism at a smaller jump explains every stray
  `-45` on a healthy client seen while soaking this. `CLOCK_MONOTONIC` is
  not supposed to do it; `now_ms` no longer lets it matter, holding the
  last reading rather than handing back a smaller one, and the idle sweep
  ignores a future stamp and says so once if it ever sees one. A server
  that drops every client when its clock hiccups is worse than one that
  loses a tenth of a second of accounting.
- **The transport frames, it does not interpret.** `server/main.c` never
  reads a field of a request or a response.
- **The replay floor cannot go backwards, even when a drop deletes the
  files that recorded it.** Every structure records the last log index
  applied to it in its own metadata, staged before the mutation so the
  mutation's commit persists both atomically — which is exactly right until
  the mutation *is* the deletion of the structure holding the record. The
  floor is a max over surviving collections, so dropping the collection that
  carried the highest index used to make it regress; with a compacted log,
  replay then resumed at the log's base, *ahead* of what the live files
  contained, and the first entry naming the dropped collection could not
  apply. `-37` is deliberately not deterministic, so the member halted — and
  replay being deterministic, it halted again on every later boot. **The
  database could not be opened again**, after nothing worse than a drop and a
  restart.

  So the **catalog** carries an applied index too: it is the one structure a
  drop both keeps and writes, and all three DDL ops make its commit their
  decisive durable act (`createIndex` writes it last, having built and
  attached; `dropIndex` and `dropCollection` write it first and then remove
  files, so a crash leaves an orphan nothing references). Only those three
  stage onto it — recording an index the catalog's next commit would carry
  *without* that commit containing the entry's mutation would let the floor
  claim an entry whose effects are not durable, which is a lost write, worse
  than the halt. `test/repro-halt-on-drop.js` reproduces the old failure
  against a build without this in one go.

  **A `dropDatabase` needs the other half**, because it removes the whole
  directory, catalog included: nothing *inside* the instance survives to
  remember, so the instance floor — a max over databases — regresses the same
  way. There the question is different. A floor below the log's base means
  replay **cannot** reach consistency, because the entries in between are
  compacted away; what *is* at the base is the committed generation the
  compaction was paired with, so `restore_if_unusable` restores it and the
  log's suffix — which begins exactly there — replays the difference,
  including the drop that started it. That is why the test asserts
  *convergence* and not merely that the server starts: the restore brings the
  dropped database back, and the replayed drop has to remove it again. Only
  when the generation is **at** the base; an older one would restore a state
  the log can no longer carry forward, which is left to halt with its files
  intact rather than quietly discarding committed data. The clamp that used to
  paper over this (raising `applied` to the base on the reasoning that the
  snapshot *is* the state at the base — true of the snapshot, and asserted of
  the live files) remains only as the backstop for an instance with no
  generation at the base at all.

  **Both halves exist twice**, because the JavaScript hosts reach neither of
  the C ones. `dbs_apply` is where the catalog gets its record and
  `restore_if_unusable` is `server/replica.c`'s, and `src/db-wal.js` drives
  its own applies through the collection API instead — so a JS-hosted
  database halted on exactly the same drop, with `Argument out of range
  (getBatch)` where C says `-37` (measured: instance floor 2 against a log
  base of 6). `Db.noteApplied`/`Db.appliedFloor` are the catalog's record on
  that side, `WalDb._applyCommand` notes the same three DDL ops, and
  `generationCanRescue` is the restore trigger for both instance openers,
  with the same two guards and the same recurring cost. Pinned by
  *a drop the log has outrun* (`db.replicated.test.js`), *a dropped database
  the log has outrun* (`db.replicated-instance.test.js`), and the floor's own
  semantics in `db.applied-index.test.js`.

  **A committed entry is not necessarily a present one.** The commit index is
  knowledge about the cluster; the log is what has physically arrived. They
  agree on a member whose log only grows, and an install makes them differ —
  adoption replaces the log with one based at the generation's boundary, which
  can sit below a commit index the member has already learned. The entries in
  between are committed and on their way from the leader, so the apply pump
  stops at the log's last entry rather than treating a missing one as
  divergence. Measured in a soak that kills leaders: a member that had applied
  23231 adopted an install at 23174, applied the three entries that had
  arrived since, and **halted for good over the fourth** (`-9`, with
  `commit 23232` against `last 23177`). An index below the log's *base* is a
  different matter and still halts: that is state the member needs and nothing
  can supply.

  **The restore is not atomic, so it says when it is under way.** It
  removes every live file and then copies the generation's back, and a crash
  inside it leaves a directory that is neither state. That is recoverable
  because it is written down:
  `__restoring__.bj` is synced at the root before the first file is removed
  and goes only when the last is durable, and a boot that finds it restores
  again whatever the floor says. The floor alone cannot be asked. It is a
  max over databases, so the first one copied back answers for all of them,
  and the member used to serve the rest short or missing. With the marker
  there and the generation gone, it refuses to start. Asserted at a spread
  of kill offsets, and on a half-restored directory built by hand, in
  `db.server.test.js`'s *reconciling a generation*.

  **And the instance now records an applied index of its own**
  (`server/applied.h`, `__applied__.bj` at the root — the one thing a
  `dropDatabase` cannot delete), which ends the cost this paragraph used to
  carry: an idle instance no longer reconciles on **every** boot after a
  drop outran its floor. The mark is written when the pump catches up with
  a dropDatabase as the last applied entry (the only moment it is
  load-bearing — every other apply leaves a per-database record of its own)
  and at install adoption, one fsync each, on no other write path.

  **It is trusted only when it covers the whole log**, and the guard is the
  design: a partial mark would lift the boot floor above the per-database
  records while entries above it still need replaying — into state the drop
  removed, which is the `-37` halt the restore exists to prevent, with the
  restore suppressed. When mark == last there is nothing left to replay and
  so nothing left to halt on; anything partial is ignored and the restore
  net stands, unchanged. Pinned three ways in *reconciling a generation*:
  *restores ONCE* (marked idle instance boots as itself), *ignores a mark
  that does not cover the log* (a doctored partial mark still restores —
  removing both guards fails exactly this test), and the interrupted-restore
  spread (a crash before the catch-up store leaves no mark, so the restore
  correctly runs again). The JS instance opener has the same mark with a
  sharper write moment — `connectWalInstance` replays synchronously at
  open, so a rescued open marks the whole log the instant it is true
  (*rescues ONCE*, `db.wal-instance.test.js`); the replicated JS opener
  honors a mark and never writes one, its pump being asynchronous.
- **A member with no history does not found a cluster that already
  exists.** Emptying a member's directory is not a crash Raft tolerates: a
  crash keeps the log, the term and the vote, and a wipe takes all three and
  brings the member back wearing the same id with no memory of what it
  promised — so it can vote twice in one term, and vote for a candidate whose
  log is missing entries its own acknowledgement helped commit. Measured both
  ways by `soak:install` once it began killing leaders: two wiped members
  electing each other and telling the member that held 7,319 committed
  entries to adopt theirs, and — with a *single* wipe — a leader answering a
  linearizable read with 768 of the 784 documents it had just acknowledged.

  A member cannot tell the two cases apart from its own disk, because a wipe
  destroys exactly the evidence it would need. So it **asks**: the peer wire
  carries a read-only `identity` message that any member answers out of its
  own files, in any role, mid-election or not — which is why it is neither a
  join nor a vote, both of which need a leader, and a leaderless moment is
  when this matters most.

  **What it takes is the VOTE, not the boot.** An empty directory beside a
  peer that has a log means one of two things, and nothing here can tell
  which: a member whose directory was emptied, or a bootstrap member whose
  first boot happened after the others began writing. So the member starts,
  replicates, is installed into, serves stale reads and acknowledges — an
  acknowledgement says "I stored this", which is true, unlike a vote — but it
  **grants no vote and never campaigns while its log is empty**
  (`rn_hold_vote_while_blank`). That is precisely what both measured failures
  needed from it, and `ping` reports it as `voteHeld` so an operator can see a
  member that is present but not counted.

  The hold ends on the only evidence that matters: **entries**. Once the log
  is non-empty this member has heard from the leader of its term and holds
  that leader's data, so comparing logs means something again. The term it
  woke into is spent **durably** first — the host writes `(term, self)` as the
  hard state before the node starts — so a restart cannot hand the vote back
  inside that term; ordinary Raft ("one vote per term, already used") does the
  rest. The residual, stated rather than hidden: a vote granted pre-wipe in a
  term *no surviving peer ever observed* is not covered, which needs a second
  member's evidence to vanish as well and is outside the single-fault model
  this addresses.

  A quorum of blanks therefore elects nobody rather than electing an empty
  log: with one surviving log between three members, no leader emerges and the
  survivor's entries stay where they are. That is the same availability the
  earlier refusal gave — and the same as losing two members of three — without
  requiring an operator to notice.

  **It used to refuse to start instead, and that was wrong.** A refusal cannot
  distinguish the two causes either, so it punished both: a placed member
  whose boot lost a race to the first write never came back. Measured in pure
  C — two members of a trio, 20 documents written, then member 3's first ever
  boot refused for ever — and covered now by *a bootstrap member that starts
  LATE joins* and *a member whose directory was emptied comes back, and cannot
  vote with it*, whose halves fail independently when either half of the fix
  is disabled.

  Only the bootstrap path holds — `--join` is how a genuinely new member
  arrives with an empty log, and it is admitted as a learner until it catches
  up, which already denies it a vote.

  Silence is not an answer, and that is the check's honest limit: a peer that
  does not reply proves nothing, so a cold boot, where nobody is up yet,
  proceeds exactly as it always did. Refusing on silence would mean no
  cluster could ever be started.

  **`--join` is covered too, and the question has to be asked first.** After
  a join, *is this id already a member* is true of a brand-new member as
  well, the join having just made it one — so the seed is asked before the
  request, and a blank directory whose id the cluster **already has** is
  refused: that is a member whose files are gone, and readmitting it puts a
  voter with no memory of its promises back into the group. A blank directory
  whose id the cluster does not have is an ordinary new member, and joining
  is exactly how it should arrive; the refusal names the remedy, which is a
  fresh id and a `--leave` for the old one. Both halves are asserted,
  because a check that refused every blank joiner would be safe and
  useless.
- **`--group N` says which cluster a directory belongs to**, and a member
  refuses to start if a peer reports a different one, or if this directory
  was written under a different one. It is **given, not derived**: the first
  attempt derived a fingerprint from the member set, on the reasoning that
  every founding member would compute the same value from the same argv with
  no consensus needed — and the suite caught two members of *one* cluster
  refusing each other. Addresses differ in spelling between a member's own
  record and the `--peer` entry another member was given, and an id set of
  `{1,2,3}` is not unique across clusters anyway, so a derived value can be
  identical across members or unique across clusters and never both. Whoever
  places the cluster is the only party that knows, which for one cluster per
  tenant is a number the control plane already has. Omit it and there is no
  identity to check — which is what every existing deployment upgrades into,
  and the history check above needs no identity at all.
- **Nothing is dropped in silence.** Every refusal is a distinct code
  with `dc_strerror` text.

## What it does not do yet

Stated here rather than discovered later.

- **Cursors are bounded and not timed out on their own.** Sixteen at
  once across all clients (`DBS_MAX_CURSORS`); the seventeenth is `-47`.
  An abandoned cursor is held until its connection ends, which the idle
  timeout bounds but does not target.
- **A sorted find still returns one frame.** Batching it is refused
  rather than faked, so a large sorted result is as large as it was.
- **No fairness between clients.** Ready connections are served in table
  order every time round the loop, so a client that always has a request
  waiting is always looked at before one further down. Nothing starves
  while requests are small; a stream of large ones from slot 0 would make
  slot 5 wait.
- **A flush that outlives the timeout can still cost a slot.** A large
  answer goes out over several passes, polled for `POLLOUT` rather than
  `POLLIN`, and only a *complete* flush resets the idle clock — so a client
  reading slowly enough can be reaped mid-answer. Stamping the clock on
  partial progress would fix it and was deliberately **not** taken: it lets
  a client trickling one byte at a time hold a slot for ever, which is the
  bound "a slot has to be earned" exists to keep. Known, bounded by
  `--idle-timeout`, and preferred to the alternative.
- **Orphan files are collected at startup, and only there.** Every DDL op
  leaves files nothing references if it is interrupted — `createIndex`
  builds before the catalog names them, `compact` writes a whole generation
  before adopting it, the drops commit the catalog first and remove files
  after — and each of them says so in the engine as "an orphan the sweep
  collects". That sweep used to be the **browser** host's alone, run on
  every `Db.open`, so this server never collected anything: an interrupted
  compaction kept a full second copy of the collection *for ever*, and (a
  second bug, since fixed) every dropped index's file with it. Found by
  `npm run crash:matrix`, which reports it as a LEAK — correct answers,
  permanently more disk.

  `dbi_sweep_all` now runs before anything is served, and `dbi_database`
  sweeps any database opened later in the process's life. Both go through
  `dbs_sweep_orphans`, which decides what is unreferenced with the same
  `dc_collection_files` the drops use, so the two cannot disagree about
  what a collection is made of. Two conditions, not one: a file must be
  unreferenced **and** be this database's, because either alone deletes the
  wrong thing — a host's own bookkeeping in the same directory survives,
  and so does a generation-0 journal an old catalog entry does not name
  (sweeping one would leave a collection unable to finish the commit it was
  in the middle of).

  **Startup is the only safe moment**, which is why it is not a background
  task: nothing else holds the database then, so no cursor is positioned in
  a file and no compaction is part-way through writing one. And a swept
  file is *news* — it means the previous run did not finish something — so
  the server says `collected N unreferenced file(s)` rather than tidying in
  silence, and says nothing at all on a clean boot.
- **No compaction scheduler for COLLECTIONS.** The engine runs no
  timers, so *when* to sweep stays with whoever is driving
  (`docs/compaction.md`) — which is what `minBytes`/`factor` are for:
  they make calling it on a timer cheap, because a sweep that finds
  nothing worth doing costs one `size()` per collection. (The LOG is
  different: `--snapshot-entries` is a transport-side policy and the
  transport has a clock, so log compaction does happen by itself.)
- **A sweep opens every collection**, and the session holds at most
  `DBS_MAX_COLLECTIONS` (32) open at once. A database with more than
  that refuses the sweep (`-38`) rather than half-doing it.
- **No change-stream pipelines, no `updateDescription`.** Two of the
  three non-goals the in-process `watch()` has (README); the third —
  resume tokens — stopped being one on a REPLICATED server, where the
  log index is the token and an overflow is a page boundary (above). A
  stream still watches one collection, whole events; without a log, an
  overflowed consumer still re-watches rather than resuming.
- **No `sort` on the find-one-and-\* family**, as above.
- **No TLS, no auth, no tenants.** Loopback by default; `--bind` and
  `--raft-bind` widen a wire consciously, and what stands between a
  widened wire and the world — TLS, auth, a private network — belongs
  to the deployment perimeter, not to the database
  (`docs/replicaton-roadmap.md` step 4 records that boundary).

## Why not `wasi:http`

`wasmtime serve` **instantiates the component once per request** —
measured, with a counter in a static that read `1` on every request. For
a database that is disqualifying rather than inconvenient: no open
collections, no page cache, no handle table, and a fresh open on every
call. It also puts two writers on the same B+ tree files the moment two
requests overlap, and wasi-filesystem has no locking to stop them.

A long-lived `wasmtime run` process with ordinary BSD sockets has none of
those problems, and the runtime is not the expensive part: the same
90-test workload takes 0.02s native, 0.16s under wasmtime, 0.33s under
Node's WASI host — and startup amortises to nothing in a process that
stays up. What does not amortise is the I/O path, and that is where the
hosts really differ:

```
Node/browser:  hostio.c      EM_JS(bjio_js_read)  ->  wasm -> JS -> fs.readSync
WASI/native:   bjio_posix.c  pread(...)           ->  wasm -> syscall
```

Every B+ tree page read in a JS host crosses into JavaScript and back.
This path deletes that bridge rather than optimising it.

`wasi:http` still earns a place as a **stateless gateway in front** of
this, and for outgoing calls. It is not the database's own interface.

## Tests

`test/db.server.test.js` drives a real process over a pipe and over a
socket, twice over — native, and wasip2 under wasmtime — with a client
that shares no code with the server, against databases the JavaScript
implementation wrote. CI builds both artifacts and sets
`NISABA_SERVER_TESTS=required`, so those suites cannot quietly stop
running.

### Under a sanitizer

`build/build-native.sh` has always sanitized the *engine*, but it links
only `server/root.c` — so `main.c`, `replica.c`, `peers.c`, `join.c` and
`instns.c`, which is every line of the poll loop, the Raft host and the
peer transport, were compiled by no sanitized build anywhere. They are
now:

```sh
./build/build-server.sh --native --san    # -> build/lib/nisaba-server-asan
./build/build-server.sh --native --tsan   # -> build/lib/nisaba-server-tsan
```

Separate outputs, because a sanitized binary must never be mistaken for
a shipping one: they run 2–3× slower and ASan's allocator makes any
memory figure meaningless. Point any suite at one with
`NISABA_SERVER_BIN`:

```sh
NISABA_SERVER_BIN=build/lib/nisaba-server-asan npx vitest run test/db.server.test.js
```

### Throughput, measured

`node test/bench-server.js --cluster 3` drives a real 3-member cluster
across the two axes that decide what a deployment gets: how many
**sockets** the work arrives on, and how many **callers** are
outstanding on each. On an M-series laptop over loopback, 2000 documents,
point lookups by `_id`:

| | 1 socket | 2 | 8 | 32 |
|---|---|---|---|---|
| **reads/s** (32 callers) | **28,800** | 27,700 | 24,900 | 19,600 |
| **writes/s** (32 callers) | 2,700 | **4,300** | 3,800 | 3,800 |

| one socket, callers | 1 | 4 | 16 | 64 |
|---|---|---|---|---|
| **reads/s** | 10,600 | 23,300 | 28,200 | **29,300** |
| **writes/s** | 1,200 | 1,700 | 2,100 | **2,400** |

Three things worth knowing, and one of them is counter-intuitive.

**More sockets make reads worse.** One connection carrying 64 pipelined
reads beats 32 connections carrying the same work, by about 50%. Nothing
is being serialised that could be parallel — the extra sockets just cost
the serving thread more poll and syscall work for the same reads. A
client pooling connections to go faster would be making itself slower.

**Reads pipeline; writes commit.** A read defers only while its quorum
barrier is unproven, and concurrent barriers share a round — so a
pipeline of reads on one socket costs about one round for the batch.
A write always defers, and `owed` allows one deferred answer per
connection, so writes are paced by the commit itself: ~2,400/s on one
socket is roughly one Raft round plus an fsync each. A second socket
overlaps two commits and buys ~60%; a third buys nothing.

**The ceiling is the thread, not the wire.** Reads plateau near 29k/s
whatever the shape of the client, which is one core's worth of engine.
That is the number any future parallel read path has to beat — and it
has to beat it *while keeping the pipelining*, because a read moved to
another thread can no longer be answered inline, and a deferred read
pays its own barrier round instead of sharing one.

That is also why `--read-threads` moves **only** long scanning reads and
leaves point lookups where they are: this plateau is what a moved point
read would have to beat, and 0.37 ms of work does not survive a queue hop
plus the loss of pipelining. What it beats instead is the *other* ceiling
— one core of scanning, ~90 scans/s at 50,000 documents — and the
interference that one scan inflicts on everybody else. Both are measured
by the last two axes of the same bench; see "Long reads, on threads of
their own" above.

**A group of one is now the fastest logged shape**, as it should be:
~0.5 ms per sequential write against ~0.7 ms for a cluster, which is a
log sync and an apply with no network in the way. It was 27 ms — one
write per tick — until `replica_wait_ms` stopped sleeping on a commit
that had already happened; see the note there, and the regression test
that pins it against a deliberately 400 ms tick.

### Concurrency

`test/db.concurrency.test.js` is the busy-server suite: deep pipelines,
many connections at once, reads racing a writer, a cursor paging while
its collection grows. Every assertion is a property with an oracle
rather than "it did not crash" — answers must pair with their own
request (the wire has no request ids), a read must see a whole state and
never half of one, and a result set must be prefix-consistent.

`npm run soak` is the same shapes for as long as you like, with the
destructive operations mixed in — compaction, `dropCollection`,
`dropIndex` — because those are what free handles and unlink files
underneath a reader:

```sh
npm run soak -- --seconds 600 --readers 16
npm run soak -- --seed 12345          # replay a workload
npm run soak -- --readThreads 4       # ...with the reads on worker threads
NISABA_SERVER_BIN=build/lib/nisaba-server-asan npm run soak
```

`--readThreads N` turns on `--raft 1` with it, because a read is moved off
the serving thread by being *deferred* and only the replicated transport
can defer one. So `0` soaks the unreplicated serial server this file always
soaked and anything above it soaks a different server; both are worth
running. It also reports the number that is actually **running** rather
than the one asked for, since the server lowers it to the machine.

A soak with threads is where the first real bug in this path turned up — a
heap-use-after-free in `pf_read` on its very first run, which is a worker
holding a view whose files a `compact` had just replaced. That is what the
drain exists for, and what `drainWaits` now makes assertable.

`npm run soak:install` is the destructive case the one above cannot reach.
A single member can only be asked to unmake one collection's files;
**adopting a snapshot install** replaces every file in the instance at once,
and arrives as a committed entry with no client request behind it. So this
one runs three members with `--snapshot-entries 4`, kills a member every few
seconds and brings it back — sometimes onto an empty directory — while stale
scanning reads are aimed at all three. A member whose log is behind the
leader's base cannot be caught up by AppendEntries, so it must be installed
into, and the reads in flight must survive it.

```sh
npm run soak:install -- --seconds 3600 --readThreads 4
npm run soak:install -- --leaderShare 0        # the follower-only churn
NISABA_SERVER_BIN=build/lib/nisaba-server-asan npm run soak:install
```

**About a third of those kills take the leader** (`--leaderShare`). It spared
leaders at first, on the reasoning that killing one measures elections and
that a leader receives no installs — true of a member while it leads, and
false of it a moment later. A former leader comes back *behind* the new one,
whose base has moved on, so it is installed into like any other lagging
member — arriving there as the member that had held the clients, the pending
writes and the outstanding proposals. The run counts how many leader kills
were actually installed back in and fails if none were, because a leader kill
that produced no install tested Raft and not this.

It found a real halt on the first long run, on all three builds: a member that
adopts an install whose boundary sits **below a commit index it already
learned** used to stop serving for good, because the apply pump treated a
committed entry that had not arrived yet as divergence. The invariant it
broke is listed above.

It also found two things about the harness, and the sharper one is worth
stating as an operating rule: **emptying a member's directory is not a crash
Raft tolerates.** A crash keeps the log, the term and the vote; a wipe takes
all three and brings the member back wearing the same id with no memory of
what it promised — so it can vote twice in one term, and vote for a candidate
whose log is missing entries its own acknowledgement helped commit. Measured
both ways: two wiped members are a quorum of blanks who elect each other and
tell the member holding the history to adopt theirs (7,319 committed entries
gone), and *one* wipe is enough — a leader answered a linearizable read with
768 of the 784 documents it had just acknowledged, its co-committer having
been wiped and then voted for the shorter log. Wiping is off by default
(`--wipeShare`), which costs little: a member killed *with* its files is
installed into anyway, because the base moves past it in a fraction of a
second. It is worth turning on for this rule specifically — a wiped member now
starts, holds its vote until it has entries, and is followed back to the
cluster, and the soak counts both (`churn cycles (N onto an empty
directory)`, and the time spent waiting for a wiped member to catch up). A
7-minute TSan run with `--wipeShare 0.3` and half the kills taking the leader:
20 blank boots, 286 installs, 39 leader kills, clean. **Replacing a member
that has lost its disk by joining a new one under a new id is still the
cleanest thing to do** — it never needs a hold — but restarting the old id no
longer costs the member its boot.

The other was the writer's model: **a lost answer is genuinely ambiguous, and
no amount of asking afterwards resolves it.** A batch proposed to a member that then died can still commit later,
under the next leader, out of the log it had already replicated — so a
retry may write those documents a second time, and the content oracle
reported a duplicate as if it were a torn read. Two documents describing the
same `n` with distinct `_id`s is at-least-once delivery, which is what a
client gets; *the same document twice in one read* is a bug, and the oracle
now separates them by `_id` rather than tolerating both. A **drop** whose
answer was lost is the one case that had to be settled rather than
characterised — left ambiguous it would leave the writer's count above what
the collection holds, and every earlier id missing for good — so it is
retried until it succeeds, which is sound because dropping an absent
collection is a no-op.

Two things about it are worth copying into any harness of this kind.

**It refuses to pass vacuously.** A run that adopted no install, moved no
read to a worker, or never once made an install wait for a reader has not
tested what it is named for, and fails saying which. That is not
hypothetical: the first version drained a reader for **one install out of
189**, because the documents were small enough that every scan finished
before adoption was ready. It takes deliberate shaping — padded documents,
capped rather than constantly dropped collections, a member away for only
a few hundred milliseconds so it comes back still holding data — to open
that window often enough to mean anything.

**It says what it was waiting for.** Every loop records its in-flight
request, and a watchdog past the deadline names any that never got an
answer. The bug this file was written to find presents as a soak that will
not finish while all three of its members answer `ping` in under 6ms — which
tells you nothing at all until something says *reader 5 has been waiting
19.1s on a stale count against member 1, having completed 7,462 before it*.

It asserts **content**, deliberately. A file closed under a reader means
a `pread` against a recycled descriptor, which returns another file's
bytes with no error at all — so every document carries its own
collection name and a duplicated field, and a run that only watched for
crashes would pass straight through the bug worth finding.
