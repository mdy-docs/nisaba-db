/**
 * A snapshot is taken while the server goes on working.
 *
 * What it is a snapshot of is settled in a moment; the copying happens
 * behind whatever is written next (server/snapcopy.h). So these ask that it
 * holds nobody up, that what it holds is one index and not a smear of
 * several, and that a database of many collections can have one at all. And
 * that it costs what has changed, without being any less of a snapshot.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { crc32 } from 'node:zlib';
import { connectServer } from '../src/db-server-client.js';
import { portAllocator } from './helpers/ports.js';

const NATIVE = path.resolve(process.env.NISABA_SERVER_BIN || 'build/lib/nisaba-server');
const nextPort = portAllocator('db.snapshot');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

describe.skipIf(!fs.existsSync(NATIVE))('nisaba-server: a snapshot under load', () => {
  let root, base, procs, clients;

  beforeEach(() => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-snapshot-'));
    base = nextPort();
    procs = [];
    clients = [];
  });
  afterEach(async () => {
    for (const c of clients) await c.close().catch(() => {});
    for (const p of procs) p.kill('SIGKILL');
    fs.rmSync(root, { recursive: true, force: true });
  });

  const dirOf = (id) => path.join(root, `m${id}`);
  const start = async (id, entries, ...extra) => {
    fs.mkdirSync(dirOf(id), { recursive: true });
    const p = spawn(NATIVE, ['--port', base + id, '--raft', id, '--raft-port', base + 20 + id,
      '--snapshot-entries', entries, ...extra].map(String),
    { cwd: dirOf(id), stdio: ['ignore', 'ignore', 'pipe'] });
    p.log = '';
    p.stderr.on('data', (d) => { p.log += d; });
    p.gone = new Promise((r) => { p.once('exit', r); });
    procs.push(p);
    for (const end = Date.now() + 20000; !p.log.includes('serving'); await sleep(5))
      if (Date.now() > end) throw new Error(`member ${id} never served; it said: ${p.log}`);
    return p;
  };
  const connect = async (id) => {
    const c = await connectServer(base + id, { keepAliveMs: 0 });
    clients.push(c);
    return c;
  };
  const taken = (p) => (p.log.match(/log compacted/g) ?? []).length;

  it('answers everybody else while the copy is made', async () => {
    await start(1, 0);
    const a = await connect(1), b = await connect(1);
    const pad = 'z'.repeat(20000);
    for (let i = 0; i < 20; i++)
      await a.db('t').collection('c').insertMany(Array.from({ length: 50 }, (_, n) => ({ n, pad })));

    let done = false, answered = 0;
    const snap = a.snapshot().then((s) => { done = true; return s; });
    while (!done) {
      await b.db('t').collection('d').insertOne({ n: answered });
      if (!done) answered++;
    }
    /* Held up for the copy, one write waits for all of it: nought or one. */
    expect(answered).toBeGreaterThan(3);
    const s = await snap;
    expect(s.files.reduce((n, f) => n + f.size, 0)).toBeGreaterThan(20e6);
    expect((await b.ping()).base).toBe(s.lastIncludedIndex);
  }, 60000);

  it('holds one index exactly, whatever was written during the copy', async () => {
    let p = await start(1, 60);
    const setup = await connect(1);
    const c = setup.db('t').collection('c');
    await c.insertOne({ n: -100 });
    await c.createIndex({ n: 1 });
    await setup.db('t').collection('sum').insertOne({ k: 'total', v: 0 });
    const pad = 'z'.repeat(50000);
    await c.insertMany(Array.from({ length: 60 }, (_, i) => ({ n: -1 - i, pad })));

    /* Two writers, so entries are always arriving behind a copy. A $inc is
     * the one that shows an entry applied twice, or not at all. */
    let inserted = 0, added = 0, stop = false;
    const writers = [
      (async () => {
        const w = (await connect(1)).db('t').collection('c');
        while (!stop) { await w.insertOne({ n: inserted, pad: 'y'.repeat(2000) }); inserted++; }
      })(),
      (async () => {
        const w = (await connect(1)).db('t').collection('sum');
        while (!stop) { await w.updateOne({ k: 'total' }, { $inc: { v: 1 } }); added++; }
      })()
    ];
    for (const w of writers) w.catch(() => {});
    for (const end = Date.now() + 20000; taken(p) < 5 && Date.now() < end; ) await sleep(5);
    expect(taken(p)).toBeGreaterThanOrEqual(5);
    p.kill('SIGKILL');              /* mid-write, and as like as not mid-copy */
    await p.gone;
    stop = true;
    await Promise.allSettled(writers);

    /* Nothing left but the snapshot and the log above it. */
    fs.rmSync(path.join(dirOf(1), 't'), { recursive: true });
    p = await start(1, 60);
    expect(p.log).toMatch(/restoring snapshot/);
    const after = await connect(1);
    const docs = after.db('t').collection('c');
    const { v } = await after.db('t').collection('sum').findOne({ k: 'total' });
    /* One more than was acknowledged can have been committed. */
    expect([added, added + 1]).toContain(v);
    const kept = await docs.countDocuments({ n: { $gte: 0 } });      /* by the index */
    expect([inserted, inserted + 1]).toContain(kept);
    expect(await docs.countDocuments({})).toBe(kept + 61);           /* by the primary */
  }, 60000);

  it('takes, and sends, one of more than 256 files', async () => {
    const p = await start(1, 0);
    const a = await connect(1);
    const N = 150;      /* over ten databases: a session holds only so many open */
    const at = (client, i) => client.db(`t${i % 10}`).collection(`c${i}`);
    for (let i = 0; i < N; i++) {
      const c = at(a, i);
      await c.insertOne({ i });
      await c.createIndex({ i: 1 });
    }
    const s = await a.snapshot();
    expect(s.files.length).toBeGreaterThan(400);
    expect(p.log).toContain('log compacted');

    /* The log is gone from under it, so this can only arrive as files. */
    const joiner = await start(2, 0, '--join', `127.0.0.1:${base + 21}`);
    for (const end = Date.now() + 40000; !joiner.log.includes('install adopted'); await sleep(50))
      if (Date.now() > end) throw new Error(`never installed; it said: ${joiner.log}`);
    const b = await connect(2);
    for (let i = 0; i < N; i++)
      expect(await at(b, i).countDocuments({ i }, { stale: true })).toBe(1);
  }, 90000);

  /* What the nth snapshot of a member wrote, by its own account. */
  const written = (p, n) => Number([...p.log.matchAll(/(\d+) bytes written/g)][n - 1][1]);
  const sizeOf = (s) => s.files.reduce((n, f) => n + f.size, 0);
  const pad = 'z'.repeat(20000);
  const fill = (c, from, n) => c.insertMany(Array.from({ length: n }, (_, i) => ({ n: from + i, pad })));
  /* Only the snapshot and the log above it are left to start from. */
  const restarted = async (p, ...dbs) => {
    p.kill('SIGKILL');
    await p.gone;
    for (const d of dbs) fs.rmSync(path.join(dirOf(1), d), { recursive: true, force: true });
    const again = await start(1, 0);
    expect(again.log).toMatch(/restoring snapshot/);
    return [again, await connect(1)];
  };

  it('writes what is new since the last one, and is whole all the same', async () => {
    let p = await start(1, 0);
    let a = await connect(1);
    const c = () => a.db('t').collection('c');
    await fill(c(), 0, 200);
    await a.db('still').collection('c').insertOne({ n: 1 });
    const first = await a.snapshot();
    expect(written(p, 1)).toBeGreaterThanOrEqual(4e6);

    await c().insertOne({ n: 200 });
    const second = await a.snapshot();
    expect(sizeOf(second)).toBeGreaterThan(sizeOf(first));
    expect(written(p, 2)).toBeLessThan(200000);
    /* One generation on the disk, not two; and every file of it whole. */
    expect(fs.readdirSync(dirOf(1)).filter((f) => f.startsWith('__snap__-1'))).toEqual([]);
    for (const f of second.files) {
      const bytes = fs.readFileSync(path.join(dirOf(1), f.name));
      expect([bytes.length, crc32(bytes)]).toEqual([f.size, f.crc]);
    }

    [p, a] = await restarted(p, 't', 'still');
    expect(await c().countDocuments({})).toBe(201);
    expect(await a.db('still').collection('c').countDocuments({})).toBe(1);

    /* Nothing is taken on trust after a restart; it is compared, and shared. */
    await c().insertOne({ n: 201 });
    await a.snapshot();
    expect(written(p, 1)).toBeLessThan(200000);
    [p, a] = await restarted(p, 't', 'still');
    expect(await c().countDocuments({})).toBe(202);
  }, 60000);

  it('does not take a new file for more of the old one', async () => {
    let p = await start(1, 0);
    let a = await connect(1);
    const t = () => a.db('t');
    const dropped = () => a.db('dropped').collection('c');
    await fill(dropped(), 0, 100);
    await fill(t().collection('compacted'), 0, 100);
    await a.snapshot();

    /* The same names, and other contents, longer than before. */
    await a.dropDatabase('dropped');
    await fill(dropped(), 5000, 150);
    await t().collection('compacted').deleteMany({ n: { $lt: 50 } });
    await t().collection('compacted').compact();
    await a.snapshot();
    await dropped().insertOne({ n: 9999 });
    await a.snapshot();

    [p, a] = await restarted(p, 't', 'dropped');
    expect(await dropped().countDocuments({})).toBe(151);
    expect(await dropped().countDocuments({ n: { $lt: 5000 } })).toBe(0);
    expect(await t().collection('compacted').countDocuments({})).toBe(50);
  }, 60000);

  it('is not spoilt by a crash while the next one was being added to it', async () => {
    let p = await start(1, 0);
    let a = await connect(1);
    await fill(a.db('t').collection('c'), 0, 50);
    const s = await a.snapshot();
    const big = s.files.reduce((m, f) => (f.size > m.size ? f : m));
    /* What such a crash leaves: the next one's bytes on the end of this. */
    fs.appendFileSync(path.join(dirOf(1), big.name), Buffer.alloc(70000, 7));

    /* A backup in progress reads what the manifest says, and no more. */
    let got = 0;
    for (let eof = false; !eof; ) {
      const r = await a.readSnapshotFile(s.gen, big.role, got);
      expect(r.size).toBe(big.size);
      got += r.data.byteLength ?? r.data.length;
      eof = r.eof;
    }
    expect(got).toBe(big.size);

    [p, a] = await restarted(p, 't');
    expect(await a.db('t').collection('c').countDocuments({})).toBe(50);
    expect(fs.statSync(path.join(dirOf(1), big.name)).size).toBe(big.size);
  }, 60000);

  it('copies a file afresh when the copy it has is damaged', async () => {
    let p = await start(1, 0);
    let a = await connect(1);
    await fill(a.db('t').collection('c'), 0, 50);
    const s = await a.snapshot();
    p.kill('SIGKILL');
    await p.gone;
    const big = s.files.reduce((m, f) => (f.size > m.size ? f : m));
    const file = path.join(dirOf(1), big.name);
    const bytes = fs.readFileSync(file);
    bytes[bytes.length >> 1] ^= 1;
    fs.writeFileSync(file, bytes);

    p = await start(1, 0);
    a = await connect(1);
    await a.db('t').collection('c').insertOne({ n: 50 });
    await a.snapshot();
    expect(written(p, 1)).toBeGreaterThanOrEqual(big.size);
    [p, a] = await restarted(p, 't');
    expect(await a.db('t').collection('c').countDocuments({})).toBe(51);
  }, 60000);

  /* Three members, and the third has missed more than the log still holds. */
  const lagging = async (docs) => {
    await start(1, 0);
    const a = await connect(1);
    await a.db('t').collection('c').insertOne({ n: -1 });
    await start(2, 0, '--join', `127.0.0.1:${base + 21}`);
    const p = await start(3, 0, '--join', `127.0.0.1:${base + 21}`);
    const c3 = await connect(3);
    for (const end = Date.now() + 20000; (await c3.ping()).applied < (await a.ping()).applied; await sleep(20))
      if (Date.now() > end) throw new Error(`member 3 never caught up; it said: ${p.log}`);
    p.kill('SIGKILL');
    await p.gone;
    for (let i = 0; i < docs; i += 50) await fill(a.db('t').collection('c'), i, 50);
    await a.db('new').collection('c').insertOne({ n: 1 });
    await a.snapshot();
    return a;
  };
  const adopted = async (p) => {
    for (const end = Date.now() + 40000; !p.log.includes('install adopted'); await sleep(10))
      if (Date.now() > end) throw new Error(`never installed; it said: ${p.log}`);
  };
  const staged = () => fs.readdirSync(dirOf(3)).filter((f) => /^__(stage|restoring)__/.test(f));
  const holds = async (c, docs) => {
    expect(await c.db('t').collection('c').countDocuments({}, { stale: true })).toBe(docs + 1);
    expect(await c.db('new').collection('c').countDocuments({}, { stale: true })).toBe(1);
    expect(staged()).toEqual([]);
  };

  /* To whichever of the first two leads: a busy machine can cost a leader its
   * place, which is not what is being asked about. Sent again even when it may
   * have happened, so what comes of it is counted by distinct value. */
  const insertAtLeader = async (members, doc) => {
    for (const end = Date.now() + 20000; ; await sleep(20)) {
      for (const m of members) {
        try {
          return await m.db('t').collection('d').insertOne(doc);
        } catch (e) {
          if (![-63, -64, -66, -80].includes(e.code) || Date.now() > end) throw e;
        }
      }
    }
  };

  it('a follower goes on being one while an install is put in place', async () => {
    const a = await lagging(2000);
    const others = [a, await connect(2)];
    const p = await start(3, 0);
    const c = await connect(3);
    let during = 0, old = 0;
    while (!p.log.includes('install adopted')) {
      const s = await c.ping();
      if (s.restoring) {
        during++;
        expect(s.applied).toBeLessThan(s.base);
        old += await c.db('t').collection('c').countDocuments({}, { stale: true }).then((n) => n === 1);
        /* And it takes what the leader sends it, which is one more vote. */
        await insertAtLeader(others, { n: during });
      }
      await sleep(1);
    }
    expect(during).toBeGreaterThan(2);
    expect(old).toBeGreaterThan(2);
    await holds(c, 2000);
    const arrived = async () => (await c.db('t').collection('d').distinct('n', {}, { stale: true })).length;
    for (const end = Date.now() + 10000; await arrived() < during && Date.now() < end; ) await sleep(10);
    expect(await arrived()).toBe(during);
  }, 90000);

  it('finishes an install it was killed in the middle of', async () => {
    await lagging(2000);
    let p = await start(3, 0);
    let c = await connect(3);
    for (const end = Date.now() + 40000; !(await c.ping()).restoring; )
      if (Date.now() > end) throw new Error(`never saw it restoring; it said: ${p.log}`);
    p.kill('SIGKILL');
    await p.gone;
    expect(p.log).not.toContain('install adopted');
    expect(staged()).toContain('__restoring__.bj');
    p = await start(3, 0);
    expect(p.log).toMatch(/an earlier restore was interrupted/);
    c = await connect(3);
    await holds(c, 2000);
  }, 90000);

  it('writes an install in place when it cannot be copied beside', async () => {
    await lagging(100);
    /* Something no file can be created over, where the first copy goes. The
     * install clears it away after: a directory is a database, and this is
     * one the snapshot does not have. */
    fs.mkdirSync(path.join(dirOf(3), '__stage__-0.bj', 'in-the-way'), { recursive: true });
    const p = await start(3, 0);
    await adopted(p);
    const c = await connect(3);
    expect(p.log).toContain('copying it now');
    await holds(c, 100);
  }, 60000);
});
