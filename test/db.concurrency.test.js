/**
 * test/db.concurrency.test.js — many clients at once, and deep pipelines.
 *
 * WHY THIS FILE EXISTS. Before it, the most this suite ever asked of one
 * server was TWO requests in flight (`db.server.test.js`'s "many clients,
 * bounded" opens two connections and issues one `countDocuments` on each).
 * Everything else that looks concurrent is one connection per cluster
 * member across separate processes. So the whole question of what happens
 * when a server is genuinely busy -- pipelined requests behind each other,
 * reads arriving while a write commits, a cursor paging while its
 * collection is written to -- was untested.
 *
 * That was survivable while `server/main.c` served one request at a time
 * on one thread and said so ("There are no threads and there is no second
 * engine"). It stops being survivable the moment anything moves off that
 * thread, and this file is the net that has to exist FIRST -- green
 * against today's serial server, so that the first red light after a
 * threading change is a real finding rather than a hole nobody had
 * looked in.
 *
 * WHAT IT ASSERTS, AND WHY EACH ONE IS CHECKABLE
 *
 * Every claim here is a property with an oracle, not "it did not crash":
 *
 *  - ANSWERS PAIR WITH REQUESTS. The wire carries no request ids; the
 *    client pairs answers to requests by arrival order (see
 *    db-server-client.js, and main.c's note on the keepalive ping that
 *    once came back as an insert's answer). So every request here asks
 *    for something only IT could be answered with, and mispairing shows
 *    up as a wrong value rather than as a hang.
 *  - READS SEE WHOLE STATES. A reader racing a writer may see the write
 *    or not see it; what it may never see is half of it. The writer
 *    keeps a document and an index entry in step, so a torn read is
 *    detectable without a reference implementation.
 *  - READS ARE PREFIX-CONSISTENT. With ids inserted in increasing order,
 *    any snapshot must be a prefix: seeing id N means seeing every id
 *    below it. A gap is a real bug; being behind is not.
 *
 * Run it against a sanitized server for the version that finds memory
 * bugs too:
 *
 *   ./build/build-server.sh --native --san
 *   NISABA_SERVER_BIN=build/lib/nisaba-server-asan npx vitest run test/db.concurrency.test.js
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { connectServer, ObjectId } from '../src/db-server-client.js';
import { portAllocator } from './helpers/ports.js';

const NATIVE = process.env.NISABA_SERVER_BIN || 'build/lib/nisaba-server';
const have = (p) => fs.existsSync(p);
const REQUIRED = process.env.NISABA_SERVER_TESTS === 'required';
const enabled = have(NATIVE);
if (REQUIRED && !enabled) {
  throw new Error(`NISABA_SERVER_TESTS=required but ${NATIVE} is missing`);
}

const DB = 'busy';
/* One window for the file: every server below is an offset from this. */
const PORT = portAllocator('db.concurrency')(200);

/*
 * `reuse` is a directory to start over the top of, and it is what a RESTART
 * means: a member brought back onto a fresh directory is a first boot with
 * extra steps, and a member that has to be caught up by a snapshot install
 * is specifically one that came back to its own files and found the leader's
 * log had moved past them.
 */
async function startServer(port, extra = [], reuse = null) {
  const dir = reuse ?? fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-conc-'));
  const proc = spawn(path.resolve(NATIVE), ['--port', String(port), ...extra], {
    cwd: dir, stdio: ['ignore', 'pipe', 'pipe']
  });
  let err = '';
  proc.stderr.on('data', (d) => { err += String(d); });
  await new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`server did not start: ${err}`)), 30000);
    proc.stderr.on('data', (d) => {
      if (String(d).includes('serving')) { clearTimeout(t); resolve(); }
    });
  });
  return { proc, dir, stderr: () => err };
}

/*
 * A filter whose scan of `coll` takes at least `ms` HERE. One `^x*y$` over
 * the x's these tests store walks every character of every document, and how
 * long that is depends on the machine: sized by hand, it was seconds once
 * and 1.18 on a newer CI runner, inside the timeout it had to outlast. So
 * one is timed, and the filter asks for as many as it takes.
 */
async function slowFilter(coll, ms) {
  const once = { pad: { $regex: '^x*y$' } };
  const started = Date.now();
  await coll.countDocuments(once);
  const took = Math.max(1, Date.now() - started);
  return { $or: Array(Math.max(1, Math.ceil(ms / took))).fill(once) };
}

describe.skipIf(!enabled)('a busy server: many clients, deep pipelines', () => {
  let proc, dir, stderr;

  beforeAll(async () => {
    /* --max-clients at its ceiling: this file's whole point is to get
     * near the bounds rather than to prove a small number works. */
    ({ proc, dir, stderr } = await startServer(PORT, ['--max-clients', '64']));
  }, 60000);

  afterAll(async () => {
    proc?.kill();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  });

  /**
   * N requests issued without awaiting any of them: the client holds a
   * FIFO of pending resolvers and the server answers in arrival order,
   * so this is the deepest pipeline the protocol allows.
   */
  it('answers a deep pipeline in order, every answer matching its own request', async () => {
    const c = await connectServer(PORT);
    try {
      const coll = c.db(DB).collection('pipe');
      const N = 200;
      // Seed distinguishable documents: doc i is the only one with n === i.
      for (let i = 0; i < N; i += 50) {
        await coll.insertMany(Array.from({ length: 50 }, (_, k) => ({ n: i + k })));
      }

      // Fire everything, await nothing, then check each answer against
      // the request that asked for it.
      const asked = Array.from({ length: N }, (_, i) => i);
      const answers = await Promise.all(asked.map((i) => coll.findOne({ n: i })));
      for (const i of asked) {
        expect(answers[i]?.n, `answer ${i} paired with the wrong request`).toBe(i);
      }
    } finally { await c.close(); }
  }, 60000);

  it('serves many connections at once, each seeing only its own answers', async () => {
    /* One collection per connection, and each asks only about its own:
     * a mispaired answer across connections is then a wrong document,
     * not a plausible one. */
    const CONNS = 24, PER = 25;
    const clients = await Promise.all(
      Array.from({ length: CONNS }, () => connectServer(PORT)));
    try {
      await Promise.all(clients.map(async (c, ci) => {
        const coll = c.db(DB).collection(`own-${ci}`);
        await coll.insertMany(Array.from({ length: PER }, (_, k) => ({ who: ci, n: k })));
      }));

      // Every connection pipelines its whole read set at once.
      await Promise.all(clients.map(async (c, ci) => {
        const coll = c.db(DB).collection(`own-${ci}`);
        const docs = await Promise.all(
          Array.from({ length: PER }, (_, k) => coll.findOne({ n: k })));
        for (let k = 0; k < PER; k++) {
          expect(docs[k]?.who, `connection ${ci} got another connection's document`).toBe(ci);
          expect(docs[k]?.n).toBe(k);
        }
      }));
    } finally {
      await Promise.all(clients.map((c) => c.close()));
    }
  }, 120000);

  /*
   * The one that matters most for anything that later moves reads off
   * the writer's thread: a reader may be BEHIND a write, and may never
   * be INSIDE one.
   */
  it('a read racing a write sees a whole state, never half of one', async () => {
    const w = await connectServer(PORT);
    const readers = await Promise.all(
      Array.from({ length: 6 }, () => connectServer(PORT)));
    try {
      const writes = w.db(DB).collection('torn');
      /* Each document carries the same fact twice. A writer that is
       * halfway through is the only way they can disagree, so equality
       * is the torn-read oracle and it needs no reference run. */
      const N = 150;
      let stop = false;

      /* Document 0 BEFORE the readers start, so the collection exists
       * when they first look. Without it a reader can arrive before the
       * writer has created it and get -37 -- a real refusal, but the
       * test's own race rather than the server's, and tolerating it here
       * would blunt the same code's ability to report a genuine one. */
      await writes.insertOne({ n: 0, echo: 0, tag: 'v0' });

      const writing = (async () => {
        for (let i = 1; i < N; i++) {
          await writes.insertOne({ n: i, echo: i, tag: `v${i}` });
        }
        stop = true;
      })();

      const reading = readers.map(async (rc) => {
        const coll = rc.db(DB).collection('torn');
        let seen = 0;
        while (!stop) {
          const docs = await coll.find({}).toArray();
          for (const d of docs) {
            expect(d.echo, `torn document at n=${d.n}`).toBe(d.n);
            expect(d.tag).toBe(`v${d.n}`);
          }
          // Prefix consistency: ids go in ascending order, so the set
          // seen must be exactly 0..max with no holes.
          const ns = docs.map((d) => d.n).sort((a, b) => a - b);
          for (let k = 0; k < ns.length; k++) {
            expect(ns[k], 'a read skipped an id below one it returned').toBe(k);
          }
          seen = Math.max(seen, ns.length);
        }
        return seen;
      });

      await writing;
      const highs = await Promise.all(reading);
      // The readers were actually reading, not spinning on an empty set.
      expect(Math.max(...highs)).toBeGreaterThan(0);
      expect(await writes.countDocuments({})).toBe(N);
      /* Worth knowing rather than asserting a number on: with the server
       * serving one request at a time and poll() round-robining, six
       * scanning readers and one writer share the thread roughly evenly,
       * so the writer's own progress is throttled by the readers. That
       * is the head-of-line cost this whole line of work exists to
       * address, visible here as wall time. */
    } finally {
      await w.close();
      await Promise.all(readers.map((c) => c.close()));
    }
  }, 120000);

  it('compiles a fresh $regex on every connection at once', async () => {
    /*
     * The one read path that touches process-lifetime state outside the
     * collection: compiling a pattern. engine/src/regex.c caches compiled
     * patterns PER THREAD and serializes the compile itself, because
     * regex-engine keeps statics only its compiler touches and documents
     * that an embedder must serialize it (RX_COMPILE_LOCK says which
     * statics, and which is one flag away from mattering).
     *
     * Every other test here reads with a plain filter, which compiles
     * nothing -- so without this one the whole compile path is
     * unreachable from the suite built to find concurrency bugs, and a
     * TSan run over it would come back green having never entered the
     * code at risk.
     *
     * The patterns must all DIFFER, or the per-thread cache answers from
     * the second read onward and nothing compiles. `(?:[0-9]+|zzz<k>)`
     * cannot match a `v<n>` tag through its second branch, so every
     * pattern selects every document however k varies, and the count is
     * still exact.
     */
    const w = await connectServer(PORT);
    const readers = await Promise.all(
      Array.from({ length: 8 }, () => connectServer(PORT)));
    try {
      const N = 60;
      const writes = w.db(DB).collection('patterns');
      for (let i = 0; i < N; i++) {
        await writes.insertOne({ n: i, echo: i, tag: `v${i}` });
      }

      /* 8 connections × 12 distinct patterns = 96 compiles, well past the
       * 8-entry cache, so eviction and re-compilation both happen. */
      const counts = await Promise.all(readers.map(async (rc, r) => {
        const coll = rc.db(DB).collection('patterns');
        const got = [];
        for (let k = 0; k < 12; k++) {
          const docs = await coll
            .find({ tag: { $regex: `^v(?:[0-9]+|zzz${r}_${k})$` } })
            .toArray();
          for (const d of docs) expect(d.tag).toBe(`v${d.n}`);
          got.push(docs.length);
        }
        return got;
      }));

      // Every one of the 96 reads saw the whole collection.
      for (const perReader of counts) {
        for (const n of perReader) expect(n).toBe(N);
      }
      // And a pattern that matches nothing still answers, rather than
      // matching everything because a stale compiled handle was reused.
      const none = await w.db(DB).collection('patterns')
        .find({ tag: { $regex: '^nothing-matches-this$' } }).toArray();
      expect(none).toHaveLength(0);
    } finally {
      await w.close();
      await Promise.all(readers.map((c) => c.close()));
    }
  }, 120000);

  it('pages a cursor while the collection is being written to', async () => {
    /* A cursor pins the tree's root at open, so it iterates a consistent
     * snapshot and simply does not see later appends (bplustree.h's
     * cursor contract). Asserted rather than assumed, because it is the
     * property every future parallel read path leans on. */
    const w = await connectServer(PORT);
    const r = await connectServer(PORT);
    try {
      const writes = w.db(DB).collection('paged');
      await writes.insertMany(Array.from({ length: 300 }, (_, i) => ({ n: i, gen: 0 })));

      const cursor = r.db(DB).collection('paged').find({}, { batchSize: 25 });
      const first = await cursor.nextBatch();
      expect(first).toHaveLength(25);

      // Append a second generation while the scan is open.
      for (let i = 0; i < 100; i++) await writes.insertOne({ n: 1000 + i, gen: 1 });

      const rest = [...first];
      for (;;) {
        const batch = await cursor.nextBatch();
        if (!batch.length) break;
        rest.push(...batch);
      }
      // Exactly the pinned snapshot: everything from generation 0, and
      // nothing appended after the cursor opened.
      expect(rest).toHaveLength(300);
      expect(rest.every((d) => d.gen === 0)).toBe(true);
      expect(await writes.countDocuments({})).toBe(400);
    } finally {
      await w.close();
      await r.close();
    }
  }, 120000);

/*
 * ---- reader threads (--read-threads, server/readers.h) --------------------
 *
 * Its own server, because the flag is per-process and the whole point is to
 * compare a server that has reader threads against the one above that does
 * not.
 *
 * Native only, like the rest of this file: wasm has no threads on either
 * target and refuses the flag outright.
 */
describe.skipIf(!enabled)('a busy server: long reads on reader threads', () => {
  /* Small, and forced through a worker by a floor of 0: correctness does
   * not need a big collection, and every second of seeding is a second of
   * CI. The measurement further down needs a big one and says so. */
  const TINY_PORT = PORT + 40;

  it('answers an offloaded read exactly as an inline one, whatever the shape', async () => {
    /*
     * --read-offload-min 0 sends EVERY scanning read to a worker, however
     * small the collection. That is not how a server would be run -- it is
     * how the worker path gets exercised by a test that takes a second
     * rather than a minute, and `movedReads` proves each read really went.
     *
     * The answers are compared against a second server running with no
     * reader threads at all, over the same requests in the same order. Not
     * against hand-written expectations: those would encode what I believe
     * the engine answers, and the property under test is that moving a read
     * changes nothing about it.
     */
    const a = await startServer(TINY_PORT, ['--raft', '1', '--read-threads', '2',
                                            '--read-offload-min', '0']);
    const b = await startServer(TINY_PORT + 1, ['--raft', '1']);
    try {
      /*
       * DETERMINISTIC _ids, so the two collections are identical down to
       * the bytes. Ordinary ObjectIds are minted client-side and carry a
       * random component, so two independently seeded servers would differ
       * in every document's id -- and, because the primary tree is keyed by
       * id, in the ORDER an unsorted find returns them. That would leave
       * this comparison unable to check ordering at all, which is one of
       * the things most worth checking about a read that moved threads.
       */
      const idOf = (i) => new ObjectId(String(i).padStart(24, '0'));
      const seed = async (port) => {
        const c = await connectServer(port);
        const coll = c.db(DB).collection('shapes');
        const ids = [];
        for (let n = 0; n < 300; n += 100) {
          const batch = Array.from({ length: 100 }, (_, k) => ({
            _id: idOf(n + k),
            n: n + k, tag: `v${n + k}`, team: (n + k) % 3 === 0 ? 'core' : 'other',
          }));
          await coll.insertMany(batch);
          ids.push(...batch.map((d) => d._id));
        }
        await coll.createIndex({ team: 1 });
        return { c, coll, ids };
      };
      const A = await seed(TINY_PORT), B = await seed(TINY_PORT + 1);

      /* Every read shape that can be offloaded, plus ones that cannot --
       * so a difference in EITHER direction shows up. */
      const shapes = [
        (k) => k.coll.countDocuments({}),
        (k) => k.coll.countDocuments({ tag: 'v7' }),
        (k) => k.coll.countDocuments({ nope: 'zz' }),
        (k) => k.coll.find({ tag: 'v7' }).toArray(),
        (k) => k.coll.find({}).toArray(),
        (k) => k.coll.find({ n: { $gt: 290 } }).toArray(),
        (k) => k.coll.find({ tag: { $regex: '^v29[0-9]$' } }).toArray(),
        (k) => k.coll.findOne({ tag: 'v42' }),
        (k) => k.coll.findOne({ nope: 'zz' }),
        (k) => k.coll.findOne({ _id: k.ids[3] }),          // ids plan: never moved
        (k) => k.coll.countDocuments({ team: 'core' }),    // equality index: not moved
        (k) => k.coll.distinct('team'),
        (k) => k.coll.distinct('tag'),
        (k) => k.coll.find({}, { sort: { n: -1 }, limit: 3 }).toArray(),
        (k) => k.coll.find({}, { projection: { tag: 1 } , limit: 2 }).toArray(),
        /* aggregate, offloadable since made_body grew error_at: both
         * pipeline halves -- a leading $match pushed into the scan, and a
         * $group over materialized documents -- and a $sort, whose order is
         * exactly what a read that moved threads could get wrong. */
        (k) => k.coll.aggregate([{ $match: { team: 'other' } }, { $count: 'n' }]).toArray(),
        (k) => k.coll.aggregate([
          { $group: { _id: '$team', total: { $sum: 1 } } },
          { $sort: { _id: 1 } }
        ]).toArray(),
      ];
      /* Everything compared, ids and order included. */
      for (let i = 0; i < shapes.length; i++) {
        const [ra, rb] = [await shapes[i](A), await shapes[i](B)];
        expect(JSON.stringify(ra), `shape ${i} differs on a reader thread`)
          .toBe(JSON.stringify(rb));
      }

      /* And they really did go to a worker -- most of them. A test that
       * exercised the inline path by accident would pass everything above. */
      const p = await A.c.ping();
      expect(p.movedReads).toBeGreaterThan(8);
      expect(p.movedReads).toBe(p.longReads);   // nothing judged long fell back

      /* A refusal travels the same way: distinct with no field is missing a
       * required one, and it must come back as a refusal rather than as a
       * dead connection. */
      await expect(A.coll.distinct('')).rejects.toThrow();
      expect((await A.c.ping()).pong).toBe(true);

      /* An aggregate's failure NAMES ITS STAGE through the offloaded path
       * -- the response shape that kept it inline for a whole release. */
      let stageErr = null;
      try { await A.coll.aggregate([{ $match: {} }, { $obliterate: {} }]).toArray(); }
      catch (e) { stageErr = e; }
      expect(stageErr, 'a bad stage did not refuse').toBeTruthy();
      expect(stageErr.message, 'the refusal lost the stage position')
        .toMatch(/stage 1/);
      expect((await A.c.ping()).pong).toBe(true);

      await A.c.close(); await B.c.close();
    } finally {
      a.proc.kill(); b.proc.kill();
      fs.rmSync(a.dir, { recursive: true, force: true });
      fs.rmSync(b.dir, { recursive: true, force: true });
    }
  }, 120000);

  it('survives a client hanging up in the middle of its own long read', async () => {
    /*
     * The socket goes while a worker is inside the scan. The answer has
     * nowhere to go -- which is fine, and is exactly what happens to a
     * write whose client leaves while it is in the log -- but the pending
     * that was waiting for it is released and its slot reused, so a
     * completion matched by pointer or by slot index would land on somebody
     * else's request. It is matched by a never-reused seq instead.
     *
     * Fifty of them, so a leak or a misdelivery has fifty chances rather
     * than one, and the server must still be serving at the end.
     */
    const port = TINY_PORT + 2;
    const { proc, dir } = await startServer(port, ['--raft', '1',
      '--read-threads', '2', '--read-offload-min', '0']);
    try {
      const seeder = await connectServer(port);
      const coll = seeder.db(DB).collection('hangup');
      for (let n = 0; n < 2000; n += 100) {
        await coll.insertMany(Array.from({ length: 100 }, (_, k) => ({ n: n + k })));
      }

      for (let i = 0; i < 50; i++) {
        const c = await connectServer(port);
        /* Issued and NOT awaited: the close lands while it is in flight. */
        c.db(DB).collection('hangup').countDocuments({ nope: 'zz' }).catch(() => {});
        await c.close().catch(() => {});
      }

      /* Still serving, still correct, and the reads that were abandoned
       * did not take anybody else's answers with them. */
      expect(await coll.countDocuments({})).toBe(2000);
      expect(await coll.findOne({ n: 1999 })).toMatchObject({ n: 1999 });
      await seeder.close();
    } finally {
      proc.kill();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }, 120000);

  it('does not reap a connection while it is waiting for its own read', async () => {
    /*
     * The idle timer takes back a slot held by a client that is not there.
     * A client owed an answer is the opposite of that -- and while it is
     * owed one, the pollset stops asking its socket for POLLIN, so the
     * quiet clock cannot advance however busy the server is on its behalf.
     * Without an exemption a read that outlives --idle-timeout gets its own
     * connection closed underneath it.
     *
     * One second of timeout, and a scan of a collection large enough to
     * take a while, repeated so the connection is owed across several
     * timeouts' worth of wall time.
     */
    const port = TINY_PORT + 6;
    const { proc, dir } = await startServer(port, ['--raft', '1',
      '--read-threads', '2', '--read-offload-min', '0', '--idle-timeout', '1']);
    try {
      const c = await connectServer(port);
      const coll = c.db(DB).collection('patient');
      /*
       * ONE read has to outlive the timeout -- many quick ones would not
       * test this, because the quiet clock is refreshed between them. A
       * plain scan of this collection takes ~30ms, so the length comes from
       * the FILTER: `^x*y$` against 2,000 x's per document walks every
       * character of every one and takes seconds, where the same scan
       * without a regex takes milliseconds.
       */
      /* The cost is documents x characters, and the SEEDING cost is bytes.
       * Fewer, wider documents buy the same scan length for less inserting
       * -- which matters because this file runs beside suites holding
       * three-member clusters on default election timeouts, and a heavy
       * neighbour is how those start losing leaders mid-test. */
      const N = 6000;
      const PAD = 'x'.repeat(4000);
      for (let n = 0; n < N; n += 100) {
        await coll.insertMany(Array.from({ length: 100 }, (_, k) => ({ n: n + k, pad: PAD })));
      }

      const slow = await slowFilter(coll, 3000);
      const started = Date.now();
      const matched = await coll.countDocuments(slow);
      const took = Date.now() - started;
      expect(matched).toBe(0);               // no document ends in y
      /* The read really did outlive the timeout -- otherwise this asserts
       * nothing at all about the exemption. */
      expect(took, `the read took ${took}ms, which is inside the 1s timeout`)
        .toBeGreaterThan(1200);

      /* THE POINT: the connection that asked is still there and still
       * usable. Without the exemption the sweep closed it mid-read and this
       * is where it fails. */
      expect((await c.ping()).pong).toBe(true);
      expect(await coll.countDocuments({ n: { $lt: 5 } })).toBe(5);
      await c.close();
    } finally {
      proc.kill();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }, 120000);

  it('does not reap a connection for silence the SERVER caused', async () => {
    /*
     * THE OTHER HALF OF THE SAME TIMER, and the half `owed` cannot cover.
     *
     * The test above protects a client waiting on its OWN answer. This one
     * is about a client waiting on somebody else's: the loop is one thread,
     * so while it is inside one long piece of work it reads from no socket at
     * all, and every other connection looks silent for exactly as long as
     * that took. Their next requests may already be sitting in their socket
     * buffers, unread. They are not owed anything, so the sweep took their
     * slots and answered -45 -- "it asked nothing", to a client that had
     * asked and been ignored.
     *
     * Found by a soak, twice, and not on a quiet machine: two sanitized
     * soaks and a twelve-way compile on twelve cores, four healthy
     * connections dropped at once. Then pinned down with --idle-timeout 1
     * against a 250,000-document collection, where a member's OWN snapshot
     * outlasts the timeout and disconnects the client that is inserting.
     *
     * Reproduced here in a second rather than a minute by making the long
     * work a read: one `^x*y$` scan of this collection walks every character
     * of every document and takes several seconds on the serving thread.
     *
     * WHICH IS WHY --read-threads 0 IS NOW STATED. It used to be the
     * default, and the day the default became `auto` this test broke -- the
     * scan was offloaded, the loop was never blocked, and the bystander was
     * genuinely silent for the whole --idle-timeout 1, so the -45 it got was
     * the timer working correctly. The property under test is the sweep's,
     * not the read path's: a pass that runs long for ANY reason must not be
     * charged to the clients that waited through it. Turning offloading off
     * is how that pass is made long cheaply and reliably.
     *
     * What still blocks the loop for seconds with the default on is a WRITE
     * -- updateMany, or a createIndex backfill, both out of scope for the
     * milestone that moved reads -- and they reach the same forgiveness in
     * the same sweep. That is the shape to reach for if this vehicle ever
     * stops being long enough.
     */
    const port = TINY_PORT + 40;
    const { proc, dir } = await startServer(port,
      ['--raft', '1', '--idle-timeout', '1', '--read-threads', '0']);
    try {
      const busy = await connectServer(port);
      const coll = busy.db(DB).collection('unheard');
      const N = 6000;
      const PAD = 'x'.repeat(4000);
      for (let n = 0; n < N; n += 100) {
        await coll.insertMany(Array.from({ length: 100 },
          (_, k) => ({ n: n + k, pad: PAD })));
      }

      const slow = await slowFilter(coll, 3000);

      /*
       * AFTER the seeding, and with the client's own keepalive off. Seeding
       * 24MB takes several seconds during which a bystander would be
       * genuinely silent -- and being reaped for that is the timer working,
       * not failing. What this test is about starts below.
       */
      const bystander = await connectServer(port, { keepAliveMs: 0 });
      expect((await bystander.ping()).pong).toBe(true);

      const started = Date.now();
      /* Not awaited: it holds the serving thread while the bystander speaks
       * into a server that cannot listen. */
      const blocking = coll.countDocuments(slow);
      await new Promise((r) => setTimeout(r, 200));      // let it get inside

      /* Sent while nobody could be heard, and it must be answered rather
       * than met with a closed socket. */
      const said = Date.now();
      const answer = await bystander.ping().catch((e) => e);
      const waited = Date.now() - said;

      expect(await blocking).toBe(0);
      const took = Date.now() - started;
      /* The stall really did outlast the timeout, or this asserts nothing. */
      expect(took, `the blocking read took ${took}ms, inside the 1s timeout`)
        .toBeGreaterThan(1500);
      expect(answer?.code, `the bystander was closed with ${answer?.code}` +
        ` after waiting ${waited}ms on a server busy for ${took}ms`).toBeUndefined();
      expect(answer.pong).toBe(true);

      /* And it is still usable afterwards, not merely answered once. */
      expect((await bystander.ping()).pong).toBe(true);
      await busy.close();
      await bystander.close();
    } finally {
      proc.kill();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }, 120000);

  it('makes an unmaking operation wait for a reader that is inside a view', async () => {
    /*
     * THE DRAIN, ASSERTED RATHER THAN RACED.
     *
     * A read view shares the live handles' ios, so it is valid exactly as
     * long as its files are only appended to. Anything that unmakes one --
     * drop, compact, index DDL, an install -- has to wait for every reader
     * to come out first, or a worker's pread lands on a descriptor that has
     * been closed and possibly reused, which returns another file's bytes
     * with NO ERROR AT ALL. The soak found that failure on its first run
     * with threads; what a soak cannot do is prove the fix RAN, because a
     * missing barrier is found by racing approximately never.
     *
     * So the server counts it. `drainWaits` is destructive operations that
     * found a reader inside a view and waited; `drainedReads` is how many
     * reads those waits were for. Both stay zero on a server that never
     * overlapped the two, which is what makes a non-zero one evidence.
     *
     * Two independent assertions per operation: the counter moved, and the
     * operation actually BLOCKED for roughly the rest of the scan. Either
     * alone could pass a broken drain -- a counter incremented without
     * waiting, or a wait that happened for an unrelated reason.
     */
    const port = TINY_PORT + 8;
    const { proc, dir } = await startServer(port, ['--raft', '1',
      '--read-threads', '2', '--read-offload-min', '0']);
    try {
      const reader = await connectServer(port);
      const other = await connectServer(port);

      /* Long enough to still be running when the destructive op arrives.
       * The length comes from the FILTER -- `^x*y$` against 4,000 x's walks
       * every character of every document -- because a plain scan of this
       * collection is milliseconds. */
      const N = 6000;
      const PAD = 'x'.repeat(4000);
      const seed = async () => {
        for (let n = 0; n < N; n += 100) {
          await other.db(DB).collection('drained').insertMany(
            Array.from({ length: 100 }, (_, k) => ({ n: n + k, pad: PAD })));
        }
      };
      await seed();

      const SLOW = { pad: { $regex: '^x*y$' } };
      /* How long one costs HERE, so the blocking bound below is derived
       * rather than guessed at on somebody else's hardware. */
      const t0 = Date.now();
      expect(await reader.db(DB).collection('drained').countDocuments(SLOW)).toBe(0);
      const scanMs = Date.now() - t0;
      expect(scanMs, `a scan takes ${scanMs}ms, too short to overlap`).toBeGreaterThan(500);

      /*
       * Every kind of unmaking, one at a time. `compact` is performed rather
       * than logged, so it drains on the REQUEST path; the index DDL and the
       * drop are logged and drain on the APPLY path. Both paths are covered
       * here, which is the point of the list rather than one example.
       */
      const cases = [
        ['compact', (db) => db.collection('drained').compact()],
        ['createIndex', (db) => db.collection('drained').createIndex({ n: 1 })],
        ['dropIndex', (db) => db.collection('drained').dropIndex('n_1')],
        ['dropCollection', (db) => db.dropCollection('drained')],
      ];
      for (const [what, run] of cases) {
        const before = await other.ping();
        /* Issued and NOT awaited: it is running on a worker by the time the
         * destructive operation below arrives. */
        const scanning = reader.db(DB).collection('drained').countDocuments(SLOW);
        await new Promise((r) => setTimeout(r, 120));   // let it get inside

        const started = Date.now();
        await run(other.db(DB));
        const blocked = Date.now() - started;
        const after = await other.ping();

        /* It waited, and it waited for a read. */
        expect(after.drainWaits, `${what} did not wait for the reader`)
          .toBeGreaterThan(before.drainWaits);
        expect(after.drainedReads).toBeGreaterThan(before.drainedReads);
        /* ...and it really blocked, for something like the rest of the
         * scan. A third of one is a wide bound for a shared machine; what
         * it excludes is a counter that moves without a wait behind it. */
        expect(blocked, `${what} returned in ${blocked}ms against a ${scanMs}ms scan`)
          .toBeGreaterThan(scanMs / 3);

        /* And the read that was waited for still got its own answer: the
         * drain DELIVERS them rather than discarding them, or every one of
         * those clients would wait forever on a reply that was built. */
        expect(await scanning, `${what} lost the reader's answer`).toBe(0);

        if (what === 'dropCollection') await seed();   // the next case needs it back
      }

      /* A destructive operation on an IDLE server waits for nothing, which
       * is what makes the assertions above evidence rather than noise. */
      const quiet = await other.ping();
      await other.db(DB).collection('drained').compact();
      expect((await other.ping()).drainWaits).toBe(quiet.drainWaits);

      await reader.close();
      await other.close();
    } finally {
      proc.kill();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }, 180000);

  it('makes a FOLLOWER wait for its own reader before applying a drop', async () => {
    /*
     * THE APPLY-PATH DRAIN, WHICH THE TEST ABOVE DOES NOT REACH.
     *
     * On a leader, a destructive request drains before it is even proposed,
     * so the drain inside the apply loop is redundant there -- removing it
     * leaves the test above passing, which is how this gap was found. The
     * apply drain earns its place on a FOLLOWER: destruction arrives as a
     * committed entry with no client request behind it, and a follower is
     * exactly the member holding read views, because stale reads are the
     * only reads it serves.
     *
     * So: two members, both with reader threads. The follower is given a
     * slow stale read. The leader drops the collection. The follower has to
     * finish with its view before applying that entry, or its worker is
     * reading a file that has been unlinked -- and a pread on a recycled
     * descriptor returns another file's bytes with no error at all.
     */
    const base = TINY_PORT + 20;
    const MEMBERS = [1, 2].map((id) => ({
      id, port: base + id, raftPort: base + 10 + id
    }));
    const argsFor = (m) => [
      '--raft', String(m.id), '--raft-port', String(m.raftPort),
      /* Wide, because this test deliberately stalls a member for most of a
       * second: at 150:300 the follower's own drain looks like a leader
       * that has gone quiet, and what fails is an election. */
      '--election-timeout', '2000:4000', '--heartbeat', '400',
      '--read-threads', '2', '--read-offload-min', '0',
      ...MEMBERS.filter((o) => o.id !== m.id)
        .flatMap((o) => ['--peer', `${o.id}@127.0.0.1:${o.raftPort}`])
    ];

    const started = [];
    try {
      for (const m of MEMBERS) started.push(await startServer(m.port, argsFor(m)));

      /* Whoever leads; the other one is the follower under test. */
      let leader = null, follower = null;
      for (let i = 0; i < 100 && !leader; i++) {
        for (const m of MEMBERS) {
          const c = await connectServer(m.port);
          const role = (await c.ping()).role;
          if (role === 'leader') leader = c; else if (role === 'follower') follower = c;
          if (![leader, follower].includes(c)) await c.close();
        }
        if (!leader || !follower) {
          for (const c of [leader, follower]) await c?.close().catch(() => {});
          leader = follower = null;
          await new Promise((r) => setTimeout(r, 200));
        }
      }
      expect(leader, 'no leader emerged').not.toBeNull();
      expect(follower, 'no follower emerged').not.toBeNull();

      const N = 6000;
      const PAD = 'x'.repeat(4000);
      for (let n = 0; n < N; n += 100) {
        await leader.db(DB).collection('replicated').insertMany(
          Array.from({ length: 100 }, (_, k) => ({ n: n + k, pad: PAD })));
      }

      /* Wait for the follower to hold all of it, then time one stale scan
       * so the assertions below are against this machine's own speed. */
      const stale = { stale: true };
      const fc = follower.db(DB).collection('replicated');
      for (let i = 0; i < 100; i++) {
        if (await fc.countDocuments({}, stale).catch(() => 0) === N) break;
        await new Promise((r) => setTimeout(r, 100));
      }
      expect(await fc.countDocuments({}, stale)).toBe(N);

      const SLOW = { pad: { $regex: '^x*y$' } };
      const t0 = Date.now();
      expect(await fc.countDocuments(SLOW, stale)).toBe(0);
      const scanMs = Date.now() - t0;
      expect(scanMs, `a stale scan takes ${scanMs}ms, too short to overlap`)
        .toBeGreaterThan(500);

      /* The follower offloads its stale reads -- which is the point: they
       * are all it serves, and a scan left on its serving thread delays
       * both its other readers and the pump keeping it current. */
      const before = await follower.ping();
      expect(before.movedReads, 'the follower offloaded nothing').toBeGreaterThan(1);

      /* A slow stale read on the follower, in flight... */
      const scanning = fc.countDocuments(SLOW, stale);
      await new Promise((r) => setTimeout(r, 120));
      /* ...while the LEADER unmakes the files underneath it. */
      expect(await leader.db(DB).dropCollection('replicated')).toBe(true);

      /* The read still gets its own answer, from the state it was captured
       * in -- the drain delivers, it does not discard. */
      expect(await scanning).toBe(0);

      /* And the follower waited, on the apply path, with no client request
       * of its own to have drained for it. */
      for (let i = 0; i < 100; i++) {
        if ((await follower.ping()).drainWaits > before.drainWaits) break;
        await new Promise((r) => setTimeout(r, 100));
      }
      const after = await follower.ping();
      expect(after.drainWaits, 'the follower applied the drop without waiting')
        .toBeGreaterThan(before.drainWaits);
      expect(after.drainedReads).toBeGreaterThan(before.drainedReads);

      /* Both members are still alive and agree the collection is gone. */
      expect((await follower.ping()).pong).toBe(true);
      await expect(fc.countDocuments({}, stale)).rejects.toMatchObject({ code: -37 });

      await leader.close();
      await follower.close();
    } finally {
      for (const s of started) {
        s.proc.kill();
        fs.rmSync(s.dir, { recursive: true, force: true });
      }
    }
  }, 180000);

  it('still answers a stale read whose files an INSTALL replaced under it', async () => {
    /*
     * THE LARGEST UNMAKING THERE IS, AND THE ANSWER MUST SURVIVE IT.
     *
     * The two drain tests above cover one collection's files going away.
     * Adopting a snapshot install replaces EVERY file in the instance at
     * once -- `adopt_install` closes the whole `dbi` and reopens it over
     * different files -- and it arrives as a committed entry on a member
     * with no client request behind it.
     *
     * The drain was there and worked. What did not was the step after it:
     * `replica_adopt` releases every parked request, on the reasoning that
     * whatever is waiting is waiting on an instance that no longer exists.
     * True when written, and false the moment a FOLLOWER began offloading
     * its stale reads -- because then the thing parked is a finished,
     * correct stale answer that the drain has just paid for, and releasing
     * it left its client owed an answer that existed nowhere. Owed, so the
     * idle sweep exempted it. It waited forever.
     *
     * Found by test/soak-install.js, which hung inside ninety seconds with
     * all three of its members answering ping in under 6ms -- a shape no
     * amount of staring at a green suite would have produced, and one that
     * only reads NOTHING like a bug until something says which loop is
     * waiting and on what.
     *
     * So: three members, an aggressive snapshot threshold, a follower taken
     * away long enough for the leader's log base to move past it, and slow
     * stale reads aimed at that follower the instant it is back. It must be
     * caught up by an install; that install must wait for the reads; and
     * every read must come back with the right answer rather than never.
     */
    const base = TINY_PORT + 34;
    const MEMBERS = [1, 2, 3].map((id) => ({
      id, port: base + id, raftPort: base + 10 + id, dir: null, proc: null
    }));
    const argsFor = (m) => [
      '--raft', String(m.id), '--raft-port', String(m.raftPort),
      /* Four entries between snapshots, so the base overtakes an absent
       * member in a fraction of a second. Without aggressive compaction
       * there is nothing for anyone to install. */
      '--snapshot-entries', '4',
      '--election-timeout', '2000:4000', '--heartbeat', '400',
      '--read-threads', '2', '--read-offload-min', '0',
      /* Longer than a scan, so a reader blocked behind an install is not
       * also racing the idle sweep -- that is a different test's subject,
       * and here it would hide this one's failure behind a -45. */
      '--idle-timeout', '300',
      ...MEMBERS.filter((o) => o.id !== m.id)
        .flatMap((o) => ['--peer', `${o.id}@127.0.0.1:${o.raftPort}`])
    ];
    const bring = async (m) => {
      const s = await startServer(m.port, argsFor(m), m.dir);
      m.dir = s.dir;
      m.proc = s.proc;
      m.stderr = s.stderr;
    };

    try {
      for (const m of MEMBERS) await bring(m);

      /** Whoever leads, and one member that does not. */
      const roles = async () => {
        const out = [];
        for (const m of MEMBERS) {
          if (!m.proc) continue;
          try {
            const c = await connectServer(m.port, { keepAliveMs: 0 });
            const role = (await c.ping()).role;
            await c.close();
            out.push({ m, role });
          } catch { /* not up */ }
        }
        return out;
      };
      /*
       * WHO LEADS IS ASKED EVERY TIME, never remembered. Not the cause of
       * anything measured -- that is below -- but a held connection to
       * yesterday's leader is a way for this test to fail while finding
       * nothing wrong with the server: under load an election can happen
       * between two goes, and then the writes below are refused, or
       * redirected to whichever member the test has just killed, so the
       * leader's base never passes the follower and no install is ever
       * necessary. Cheap to rule out, and this file's own scan-scaling
       * tests load the machine hard enough to make it worth ruling out.
       */
      const leaderNow = async () => {
        for (let i = 0; i < 150; i++) {
          const who = (await roles()).find((x) => x.role === 'leader');
          if (who) return who.m;
          await new Promise((r) => setTimeout(r, 200));
        }
        return null;
      };
      const first = await leaderNow();
      expect(first, 'no leader emerged').toBeTruthy();
      let up = 0;
      for (let i = 0; i < 50 && up < 3; i++) {
        up = (await roles()).length;
        if (up < 3) await new Promise((r) => setTimeout(r, 200));
      }
      expect(up, 'not every member came up').toBe(3);

      const N = 4000;
      const PAD = 'x'.repeat(600);
      {
        const lead = await connectServer(first.port);
        const coll = lead.db(DB).collection('installed');
        for (let n = 0; n < N; n += 200) {
          await coll.insertMany(Array.from({ length: 200 },
            (_, k) => ({ n: n + k, pad: PAD })));
        }
        await lead.close();
      }

      const stale = { stale: true };
      /* Matches nothing and walks every character of every document, which
       * is what makes a read long enough to still be running when the
       * install it is racing adopts. */
      const SLOW = { pad: { $regex: '^x*y$' } };

      /*
       * Up to six goes, each one: take a follower away, write until an
       * install is the only way it can catch up, bring it back, and keep
       * four slow stale reads running on it until the install has actually
       * been adopted. The loop ends as soon as one of those installs
       * drained a reader, and the assertions afterwards are that it did.
       *
       * THE READS LOOP RATHER THAN FIRING ONCE, and the window ends on the
       * adoption rather than on a sleep. Four reads issued once take a few
       * hundred milliseconds; an install of this collection takes about the
       * same, so a go that fired once and moved on was a coin toss on an
       * idle machine and a lost cause on a loaded one -- and losing it
       * killed the follower again mid-transfer, so its `last` never moved
       * and six goes in a row could produce no install at all. THAT is what
       * the suite was failing on, one run in five, having found nothing
       * wrong with the server: a follower stuck 2,500 entries behind a base
       * of 4,001, identical in all six goes. It is not slowness in the
       * server -- a follower left down for 3,200 entries and then brought
       * back is installed in half a second, measured -- it was this test
       * never letting one finish.
       */
      let installDrains = 0, answered = 0, installs = 0;
      let victim = null;
      for (let go = 0; go < 6 && !installDrains; go++) {
        const leaderM = await leaderNow();
        expect(leaderM, `go ${go}: nobody is leading`).toBeTruthy();
        victim = MEMBERS.find((m) => m !== leaderM && m.proc);
        expect(victim, `go ${go}: no follower to take away`).toBeTruthy();

        /* What the follower has, from the follower, before it goes: an
         * install is necessary exactly when the leader's base passes THIS,
         * because a leader cannot send entries at or below its own base. */
        const at = await connectServer(victim.port, { keepAliveMs: 0 });
        const behind = (await at.ping()).last;
        await at.close();

        victim.proc.kill();
        await new Promise((r) => victim.proc.once('exit', r));
        victim.proc = null;

        /*
         * Write until that is true, rather than writing a fixed amount and
         * hoping. --snapshot-entries 4 means a handful of entries does it;
         * the loop is what makes "a handful" a fact instead of an estimate,
         * and it re-resolves the leader if one of these writes is refused
         * because leadership moved mid-churn.
         */
        let lead = await connectServer(leaderM.port, { keepAliveMs: 0 });
        let base = 0;
        for (let i = 0; i < 60; i++) {
          base = (await lead.ping()).base;
          if (base > behind) break;
          try {
            await lead.db(DB).collection('churn').insertMany(
              Array.from({ length: 50 }, (_, k) => ({ n: i * 50 + k })));
          } catch (e) {
            /* Leadership moved: find it again rather than failing on a
             * refusal that says nothing about the barrier under test. */
            await lead.close().catch(() => {});
            const now = await leaderNow();
            expect(now, `go ${go}: leadership went nowhere`).toBeTruthy();
            lead = await connectServer(now.port, { keepAliveMs: 0 });
          }
        }
        await lead.close().catch(() => {});
        expect(base, `go ${go}: the leader's base (${base}) never passed the` +
          ` follower's last entry (${behind}), so an install was never` +
          ' necessary and this go tested nothing').toBeGreaterThan(behind);

        await bring(victim);
        const adopted = () =>
          (victim.stderr().match(/snapshot install adopted/g) || []).length;
        const readers = await Promise.all(Array.from({ length: 4 },
          () => connectServer(victim.port, { keepAliveMs: 0 })));

        /*
         * Every answer bounded, so a failure SAYS what happened. The bug is
         * a read that never comes back, and awaiting one plainly turns that
         * into "the test timed out after four minutes" -- true, unhelpful,
         * and four minutes long. Thirty seconds is many times the scan and
         * many times an adoption; nothing legitimate is still going then.
         */
        const NEVER = Symbol('never answered');
        const bounded = (p) => Promise.race([p, new Promise((r) => {
          const t = setTimeout(() => r(NEVER), 30000); t.unref?.();
        })]);

        /* Each reader keeps asking until the window closes, so one of them
         * is inside a view whenever adoption becomes ready. Every answer is
         * kept: 0 -- the answer to SLOW against a collection of x's,
         * whichever state it is read from -- or a refusal that is correct
         * while the state machine moves. A read that stops answering ends
         * that reader's loop rather than spinning on a dead socket. */
        let stop = false;
        const outcomes = [];
        const loops = readers.map(async (c) => {
          while (!stop) {
            const v = await bounded(
              c.db(DB).collection('installed').countDocuments(SLOW, stale)
                .then((x) => { answered++; return x; })
                .catch((e) => e?.code ?? e?.message));
            outcomes.push(v);
            if (v === NEVER || typeof v === 'string') break;
          }
        });

        /* The window: until the install has been adopted, plus a moment for
         * whichever read was inside the drain to come back with it. */
        for (let i = 0; i < 200 && !adopted(); i++) {
          await new Promise((r) => setTimeout(r, 50));
        }
        await new Promise((r) => setTimeout(r, 300));
        stop = true;
        await Promise.all(loops);

        for (const v of outcomes) {
          expect(v, 'a stale read across an install was never answered:' +
                    ' its worker finished and the answer was dropped').not.toBe(NEVER);
          /* -66 while the state machine is moving, or -37 if the install
           * arrived before this member had the collection, are correct
           * answers. A number that is not 0 is not. */
          expect([0, -66, -37, 'ECONNRESET'],
            `a stale read across an install answered ${String(v)}`).toContain(v);
        }

        const after = await connectServer(victim.port, { keepAliveMs: 0 });
        const p = await after.ping();
        installDrains = p.installDrains ?? 0;
        await after.close();
        installs += adopted();
        await Promise.all(readers.map((c) => c.close().catch(() => {})));
      }

      /* It happened at all... */
      expect(installs, 'no install was ever adopted, so nothing was tested')
        .toBeGreaterThan(0);
      /* ...it waited for a reader, which is the barrier under test... */
      expect(installDrains, 'no install ever waited for a reader')
        .toBeGreaterThan(0);
      /* ...and the reads it waited for were answered rather than dropped,
       * which is the bug. */
      expect(answered, 'a stale read was never answered at all')
        .toBeGreaterThan(0);
    } finally {
      for (const m of MEMBERS) {
        m.proc?.kill();
        if (m.dir) fs.rmSync(m.dir, { recursive: true, force: true });
      }
    }
  }, 240000);

  it('keeps small reads fast while another client scans', async () => {
    /*
     * THE MEASUREMENT THIS WHOLE MILESTONE EXISTS FOR.
     *
     * Measured at 50,000 documents: with no reader threads, one connection
     * running a scanning count took eight connections of point lookups from
     * 53,152 reads in three seconds to 2,160 -- FOUR PERCENT -- and their
     * median from 0.35ms to 11.08ms, which is one scan exactly. With one
     * reader thread the same eight held 91% and a median of 0.35ms, and
     * scan throughput did not fall.
     *
     * Asserted here at a smaller size and with a wide bound, because this
     * runs on whatever CI is given: 8,000 documents (a ~1.8ms scan against
     * a ~0.35ms lookup), and the requirement is HALF of idle throughput
     * where the unthreaded server manages a twentieth. Both margins are
     * large; the effect is 20x, and the bound is 10x off the failure.
     */
    const port = TINY_PORT + 4;
    const N = 8000;
    const { proc, dir } = await startServer(port,
      ['--raft', '1', '--read-threads', '2', '--max-clients', '32']);
    try {
      const seeder = await connectServer(port);
      const items = seeder.db(DB).collection('isolated');
      const ids = [];
      while (ids.length < N) {
        const r = await items.insertMany(Array.from({ length: 100 },
          (_, k) => ({ n: ids.length + k, pad: 'x'.repeat(60) })));
        ids.push(...Object.values(r.insertedIds));
      }
      const pick = () => ids[(Math.random() * ids.length) | 0];

      const readers = await Promise.all(Array.from({ length: 8 }, () => connectServer(port)));
      const round = async (ms) => {
        const stop = Date.now() + ms;
        let n = 0;
        await Promise.all(readers.map(async (c) => {
          const coll = c.db(DB).collection('isolated');
          while (Date.now() < stop) { await coll.findOne({ _id: pick() }); n++; }
        }));
        return n;
      };

      await round(300);                       // warm
      const idle = await round(1000);

      let go = true, scans = 0;
      const scanner = await connectServer(port);
      const scanning = (async () => {
        const coll = scanner.db(DB).collection('isolated');
        while (go) { await coll.countDocuments({ pad: 'zzzzzz' }); scans++; }
      })();
      const busy = await round(1000);
      go = false; await scanning;

      const held = busy / idle;
      /* The scanner was really scanning -- otherwise this asserts nothing. */
      expect(scans, 'no scan ran, so nothing was competing').toBeGreaterThan(2);
      expect((await scanner.ping()).movedReads,
        'the scans were not offloaded').toBeGreaterThan(2);
      expect(held, `held ${(held * 100).toFixed(0)}% of idle throughput` +
                   ` (${busy} vs ${idle}) while one client scanned`)
        .toBeGreaterThan(0.5);

      await Promise.all([...readers, scanner, seeder].map((c) => c.close().catch(() => {})));
    } finally {
      proc.kill();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }, 180000);

  /*
   * ---- and the second axis: N workers doing N scans at once ---------------
   *
   * Everything above this point would be satisfied by ONE worker: isolation
   * is a matter of a scan not being on the serving thread, and one thread
   * that is not the serving thread delivers it. N was chosen over one for a
   * second reason -- scan throughput itself -- and that is a claim about
   * SCALING which no measurement with a single scanner can support.
   *
   * Measured at 50,000 documents on six cores, scans/s by workers x
   * concurrent scanners:
   *
   *        scanners:      1       2       4       8
   *   0 workers        87.0    89.6    89.4    89.1
   *   1                86.7    89.5    90.1    89.6
   *   2                87.1   167.9   172.6   173.5
   *   4                87.4   168.5   306.1   331.4
   *   8                85.5   153.2   310.4   396.6
   *
   * Three things in that table, and the last two are why the assertion
   * below is shaped the way it is. One scanner never scales, whatever the
   * worker count, because one scan is one thread's work. Scaling tops out
   * near the CORE count rather than the worker count -- 4.4x at eight
   * workers on six cores -- so the ceiling is the machine's, and the
   * server now lowers --read-threads to it. And eight workers were slightly
   * WORSE than four at one and two scanners (85.5 vs 87.4, 153.2 vs 168.5),
   * which is the oversubscription that lowering is there to prevent.
   *
   * A $regex filter scaled identically (3.3 -> 14.9 scans/s, 4.5x), so
   * serializing pattern compilation -- the one process-global a reader can
   * reach -- costs nothing measurable at this shape: a compile is
   * microseconds against a scan of hundreds of milliseconds.
   */
  const CPUS = os.availableParallelism?.() ?? os.cpus().length;
  /*
   * The two tests below MEASURE, and a sanitized binary is the wrong thing
   * to measure. TSan carries per-thread shadow and trace state, which is
   * the memory the second one attributes to a worker: 8.85 MB each under
   * TSan against 2.35 MB in the build anyone runs, so the bound would have
   * to be loosened past the point of catching anything. It also distorts
   * thread scheduling enough to make the first one's ratio marginal.
   *
   * Everything else in this file is a CORRECTNESS test and is exactly what
   * the sanitized runs are for; these two skip there rather than being
   * given bounds wide enough to pass under a sanitizer, which would be
   * bounds wide enough to pass anything.
   */
  const SANITIZED = /-(a|t|ub|m)san/.test(NATIVE);

  it.skipIf(CPUS < 4 || SANITIZED)('scans more collections at once when it has more workers', async () => {
    /*
     * Two servers, identical but for the worker count, given the same work:
     * four connections scanning back to back. The unthreaded one is the
     * control, and it is a control rather than a remembered number because
     * it measures THIS machine while it is as loaded as the other run is.
     *
     * The bound is 1.6x against a measured 3.4x, for four workers. A CI
     * runner has four cores and so gets two, whose ceiling is 2x and which
     * measured 1.53x to 1.56x on a bad day: for them it is 1.3x. Wide because
     * CI is shared: what it excludes is a pool that serializes, at about
     * 1x, which is the failure worth a test -- N workers behind one lock read
     * exactly like one worker, and every assertion above would still pass.
     */
    const SCANNERS = 4;
    const N = 12000;
    const PAD = 'x'.repeat(120);

    /** scans/s that `port`'s server sustains with SCANNERS clients. */
    const scanRate = async (threads, port) => {
      const s = await startServer(port, ['--raft', '1', '--max-clients', '32',
        '--read-threads', String(threads), '--read-offload-min', '0']);
      try {
        const seeder = await connectServer(port);
        const coll = seeder.db(DB).collection('scaled');
        for (let n = 0; n < N; n += 200) {
          await coll.insertMany(Array.from({ length: 200 },
            (_, k) => ({ n: n + k, pad: PAD })));
        }
        await seeder.close();

        const cs = await Promise.all(Array.from({ length: SCANNERS },
          () => connectServer(port)));
        const run = async (ms) => {
          const stop = Date.now() + ms;
          let n = 0;
          await Promise.all(cs.map(async (c) => {
            const cl = c.db(DB).collection('scaled');
            /* Matches nothing, so every scan walks the whole collection --
             * the answer is not the point, the walk is. */
            while (Date.now() < stop) { await cl.countDocuments({ pad: 'zzzz' }); n++; }
          }));
          return n;
        };
        await run(300);                                   // warm
        const t0 = Date.now();
        const did = await run(2000);
        const rate = did / ((Date.now() - t0) / 1000);
        const moved = (await cs[0].ping()).movedReads;
        await Promise.all(cs.map((c) => c.close().catch(() => {})));
        return { rate, moved };
      } finally {
        s.proc.kill();
        fs.rmSync(s.dir, { recursive: true, force: true });
      }
    };

    /* Never more than the machine can spare, or the "more workers" server
     * is a server whose extra workers were lowered away again. */
    const workers = Math.min(SCANNERS, CPUS - 2);
    const one = await scanRate(0, TINY_PORT + 30);
    const many = await scanRate(workers, TINY_PORT + 31);

    expect(one.moved, 'a server with no reader threads moved a read').toBe(0);
    expect(many.moved, 'the scans were not offloaded').toBeGreaterThan(4);
    /* Both really scanned, or the ratio below is a ratio of noise. */
    expect(one.rate, `only ${one.rate.toFixed(1)} scans/s with no workers`)
      .toBeGreaterThan(5);

    const scaled = many.rate / one.rate;
    expect(scaled, `${workers} workers did ${many.rate.toFixed(1)} scans/s` +
                   ` against ${one.rate.toFixed(1)} on the serving thread` +
                   ` (${scaled.toFixed(2)}x)`).toBeGreaterThan(workers > 2 ? 1.6 : 1.3);
  }, 240000);

  it.skipIf(CPUS < 4 || SANITIZED)('costs a bounded, non-growing amount of memory per worker', async () => {
    /*
     * WHAT A WORKER COSTS, measured rather than assumed -- because the
     * assumption was wrong by twenty times. The plan for this said a worker
     * costs "up to 8 x ~19.5 KB of compiled-pattern cache" (regex.c's own
     * arithmetic, and correct about the cache itself). Measured at eight
     * workers under a fresh $regex on every read: 7.3 MB -> 35.9 MB, about
     * 3.5 MB each.
     *
     * Where it goes, by difference. A worker running plain scans costs
     * ~0.06 MB. One running a SINGLE repeated pattern -- so it compiles
     * once and hits its cache forever after -- costs ~0.3 MB. One handed a
     * new pattern per read costs ~2.3-3.5 MB. So the cost is not the cache
     * but the CHURN: compiling allocates and frees, and a per-thread
     * allocator keeps the freed pages. Eight workers on the worst shape
     * this server has is ~29 MB, which is affordable and is now a number.
     *
     * The distinction that matters is retention versus leak, so this test
     * asserts the second one too: over 36,000 fresh compiles RSS went 26.1
     * -> 28.5 MB and was flat from 45s on. A per-worker cost that has a
     * ceiling is a price; one that does not is a bug that a bounded cache
     * would have hidden from every other test here.
     */
    const N = 3000;
    const PAD = 'x'.repeat(80);
    const WORKERS = Math.min(8, CPUS - 2);

    /** Resident KB, straight from the OS: what a deployment is billed for. */
    const rssKb = (pid) => {
      const out = spawnSync('ps', ['-o', 'rss=', '-p', String(pid)], { encoding: 'utf8' });
      const kb = Number(String(out.stdout).trim());
      return Number.isFinite(kb) && kb > 0 ? kb : 0;
    };

    /*
     * `churn` runs fresh-pattern reads for `ms` and reports RSS halfway
     * through and at the end. Fresh every time: a fixed pattern is a cache
     * hit from the second read on, and would measure nothing.
     */
    const churn = async (threads, port) => {
      const s = await startServer(port, ['--raft', '1', '--max-clients', '32',
        '--read-threads', String(threads), '--read-offload-min', '0']);
      try {
        const seeder = await connectServer(port);
        const coll = seeder.db(DB).collection('sized');
        for (let n = 0; n < N; n += 200) {
          await coll.insertMany(Array.from({ length: 200 },
            (_, k) => ({ n: n + k, pad: PAD })));
        }
        await seeder.close();

        const cs = await Promise.all(Array.from({ length: 8 }, () => connectServer(port)));
        let k = 0, reads = 0, half = 0;
        const t0 = Date.now(), MS = 6000;
        await Promise.all(cs.map(async (c) => {
          const cl = c.db(DB).collection('sized');
          while (Date.now() - t0 < MS) {
            await cl.countDocuments({ pad: { $regex: `^q${k++}zz$` } });
            reads++;
            if (!half && Date.now() - t0 > MS / 2) half = rssKb(s.proc.pid);
          }
        }));
        const end = rssKb(s.proc.pid);
        await Promise.all(cs.map((c) => c.close().catch(() => {})));
        return { half, end, reads };
      } finally {
        s.proc.kill();
        fs.rmSync(s.dir, { recursive: true, force: true });
      }
    };

    const none = await churn(0, TINY_PORT + 32);
    const many = await churn(WORKERS, TINY_PORT + 33);

    /* ps is not available everywhere; a missing number is not a failure. */
    if (!none.end || !many.end) return;
    expect(many.reads, 'no reads ran, so nothing was measured').toBeGreaterThan(50);

    const perWorkerKb = (many.end - none.end) / WORKERS;
    /* 8 MB against a measured 3.5, so this fails on a change of KIND --
     * a per-view buffer that scales with the collection, a cache that
     * grew a dimension -- rather than on a busy machine's rounding. */
    expect(perWorkerKb, `${WORKERS} workers cost` +
      ` ${((many.end - none.end) / 1024).toFixed(1)} MB,` +
      ` ${(perWorkerKb / 1024).toFixed(2)} MB each` +
      ` (${(none.end / 1024).toFixed(1)} -> ${(many.end / 1024).toFixed(1)} MB)`)
      .toBeLessThan(8 * 1024);

    /* And it has a ceiling: the second half of the run, with as many fresh
     * compiles as the first, must not cost what the first half did. 1.5x is
     * wide against a measured ~1.05, and what it catches is unbounded
     * growth rather than a slow one. */
    expect(many.end, `RSS went ${(many.half / 1024).toFixed(1)} ->` +
      ` ${(many.end / 1024).toFixed(1)} MB over the second half of` +
      ` ${many.reads} reads: it is not settling`)
      .toBeLessThan(many.half * 1.5);
  }, 240000);
});

  it('says nothing alarming on stderr through all of it', () => {
    /* A sanitized build reports on stderr and keeps going for anything
     * UBSan can recover from; without this the suite would pass while
     * the report scrolled past. */
    const text = stderr();
    expect(text).not.toMatch(/runtime error|AddressSanitizer|ThreadSanitizer|LeakSanitizer/);
  });
});
