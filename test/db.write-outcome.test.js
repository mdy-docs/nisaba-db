/*
 * What a client is told about a write whose leader was replaced while it was
 * in flight. "It did not happen" (-64) is a promise: a gateway sends the
 * write again on the strength of it, so one that did happen is stored twice.
 *
 * Each round freezes the followers, hands the leader a write -- which it
 * sends them, into sockets nobody is reading -- then freezes the leader and
 * wakes the followers. They elect one of themselves, with or without the
 * write depending on what each read first, and the old leader wakes to find
 * out. Every answer is legal so long as it is true.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { connectServer } from '../src/db-server-client.js';
import { portAllocator } from './helpers/ports.js';

const NATIVE = path.resolve(process.env.NISABA_SERVER_BIN || 'build/lib/nisaba-server');
const nextPort = portAllocator('db.write-outcome');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const LOST = -64, UNKNOWN = -80;

async function until(what, fn, ms = 20000) {
  const end = Date.now() + ms;
  let last;
  while (Date.now() < end) {
    try { const got = await fn(); if (got) return got; } catch (e) { last = e; }
    await sleep(20);
  }
  throw new Error(`never happened: ${what}${last ? ` (${last.message})` : ''}`);
}

describe.skipIf(!fs.existsSync(NATIVE))('nisaba-server: a write whose leader is replaced', () => {
  const IDS = [1, 2, 3];
  let root, base, procs, clients;

  beforeEach(async () => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-outcome-'));
    base = nextPort();
    procs = new Map();
    clients = new Map();
    for (const id of IDS) start(id);
    for (const id of IDS) await dial(id);
  });
  afterEach(async () => {
    for (const p of procs.values()) { p.kill('SIGCONT'); p.kill('SIGKILL'); }
    await Promise.all([...clients.values()].map((c) => c.close().catch(() => {})));
    fs.rmSync(root, { recursive: true, force: true });
  });

  const start = (id) => {
    const cwd = path.join(root, `m${id}`);
    fs.mkdirSync(cwd, { recursive: true });
    const p = spawn(NATIVE, ['--port', base + id, '--raft', id, '--raft-port', base + 20 + id,
      ...IDS.filter((o) => o !== id).flatMap((o) => ['--peer', `${o}@127.0.0.1:${base + 20 + o}`])
    ].map(String), { cwd, stdio: ['ignore', 'ignore', 'pipe'] });
    p.log = '';
    p.stderr.on('data', (d) => { p.log += d; });
    procs.set(id, p);
  };
  const dial = async (id) => {
    await until(`member ${id} serves`, () => procs.get(id).log.includes('serving'));
    clients.set(id, await connectServer(base + id, { keepAliveMs: 0 }));
  };

  const signal = (ids, sig) => { for (const id of ids) procs.get(id).kill(sig); };
  const leaderOf = (ids) => until('a leader', async () => {
    for (const id of ids)
      if ((await clients.get(id).ping()).role === 'leader') return id;
    return 0;
  });
  const coll = (id) => clients.get(id).db('t').collection('c');
  const settledLeader = () => until('a leader that takes writes', async () => {
    const id = await leaderOf(IDS);
    await coll(id).insertOne({ warm: true });
    return id;
  });

  it('is never told it did not happen when it did', async () => {
    const outcomes = [];
    for (let i = 0; i < 12; i++) {
      const leader = await settledLeader();
      const rest = IDS.filter((id) => id !== leader);
      signal(rest, 'SIGSTOP');
      const answer = coll(leader).insertMany([{ i, k: 0 }, { i, k: 1 }])
        .then(() => 'stored', (e) => e.code ?? e.message);
      await sleep(40);
      signal([leader], 'SIGSTOP');
      signal(rest, 'SIGCONT');
      await leaderOf(rest);
      signal([leader], 'SIGCONT');
      outcomes.push(await answer);
    }

    const leader = await settledLeader();
    const docs = await coll(leader).find({ i: { $exists: true } }).toArray();
    const stored = outcomes.map((_, i) => docs.filter((d) => d.i === i).length);
    const told = outcomes.map((o, i) => `${o}:${stored[i]}`);
    for (const [i, o] of outcomes.entries()) {
      expect(['stored', LOST, UNKNOWN], told.join(' ')).toContain(o);
      if (o === 'stored') expect(stored[i], told.join(' ')).toBe(2);
      if (o === LOST) expect(stored[i], told.join(' ')).toBe(0);
    }
  }, 90000);

  it('is told it did not happen when nobody else ever had it', async () => {
    const leader = await settledLeader();
    const rest = IDS.filter((id) => id !== leader);
    signal(rest, 'SIGSTOP');
    const answer = coll(leader).insertOne({ gone: true }).then(() => 'stored', (e) => e.code ?? e.message);
    await sleep(40);
    signal([leader], 'SIGSTOP');
    /* Killed with the write still in their sockets, and it goes with them. */
    for (const id of rest) {
      const gone = new Promise((r) => { procs.get(id).once('exit', r); });
      procs.get(id).kill('SIGKILL');
      await gone;
      await clients.get(id).close().catch(() => {});
      start(id);
    }
    for (const id of rest) await dial(id);
    const next = await leaderOf(rest);
    await coll(next).insertOne({ warm: true });
    signal([leader], 'SIGCONT');
    expect(await answer).toBe(LOST);
    expect(await coll(await settledLeader()).countDocuments({ gone: true })).toBe(0);
  }, 60000);
});
