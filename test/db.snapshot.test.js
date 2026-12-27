/**
 * A snapshot is taken while the server goes on working.
 *
 * What it is a snapshot of is settled in a moment; the copying happens
 * behind whatever is written next (server/snapcopy.h). So these ask that it
 * holds nobody up, that what it holds is one index and not a smear of
 * several, and that a database of many collections can have one at all.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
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
});
