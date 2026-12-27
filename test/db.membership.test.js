/**
 * What a member of a real cluster still knows after a restart.
 *
 * Real nisaba-server processes, killed and started again without --join, as
 * docs/clustering.md says they may be. Both faults here were found by
 * test/native/raft_sim.c, whose host half is a restatement of the server's;
 * these are the server itself.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { connectServer } from '../src/db-server-client.js';
import { portAllocator } from './helpers/ports.js';

const NATIVE = path.resolve(process.env.NISABA_SERVER_BIN || 'build/lib/nisaba-server');
const nextPort = portAllocator('db.membership');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function until(what, fn, ms = 20000) {
  const end = Date.now() + ms;
  let last;
  while (Date.now() < end) {
    try { if (await fn()) return; } catch (e) { last = e; }
    await sleep(50);
  }
  throw new Error(`never happened: ${what}${last ? ` (${last.message})` : ''}`);
}

describe.skipIf(!fs.existsSync(NATIVE))('nisaba-server: a restarted member', () => {
  let root, base, procs;

  beforeEach(() => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-membership-'));
    base = nextPort();
    procs = new Map();
  });
  afterEach(() => {
    for (const p of procs.values()) p.kill('SIGKILL');
    fs.rmSync(root, { recursive: true, force: true });
  });

  const start = (id, entries, join) => {
    const cwd = path.join(root, `m${id}`);
    fs.mkdirSync(cwd, { recursive: true });
    const p = spawn(NATIVE, ['--port', base + id, '--raft', id, '--raft-port', base + 20 + id,
      '--snapshot-entries', entries,
      ...(join ? ['--join', `127.0.0.1:${base + 21}`] : [])].map(String),
      { cwd, stdio: ['ignore', 'ignore', 'pipe'] });
    p.log = '';
    p.stderr.on('data', (d) => { p.log += d; });
    procs.set(id, p);
    return p;
  };
  const serving = async (id) => {
    try {
      await until(`member ${id} serves`, () => procs.get(id).log.includes('serving'));
    } catch (e) {
      throw new Error(`${e.message}; it said: ${procs.get(id).log}`);
    }
  };
  const stop = async (id) => {
    const p = procs.get(id);
    const gone = new Promise((r) => { p.once('exit', r); });
    p.kill('SIGKILL');
    await gone;
  };
  const on = async (id, fn) => {
    const c = await connectServer(base + id, { keepAliveMs: 0 });
    try { return await fn(c); } finally { await c.close().catch(() => {}); }
  };
  const insert = (id, n, tag) => on(id, async (c) => {
    for (let i = 0; i < n; i++) await c.db('t').collection('c').insertOne({ tag, i });
  });
  /* Through whichever of `ids` leads: on a busy machine that can move. */
  const insertAny = async (ids, n, tag) => {
    let took = 0;
    for (let i = 0; i < n; i++) {
      await until(`a leader takes write ${i}`, async () => {
        for (const id of took ? [took, ...ids] : ids) {
          try {
            await on(id, (c) => c.db('t').collection('c').insertOne({ tag, i }));
            took = id;
            return true;
          } catch { /* not this one, or not yet */ }
        }
        return false;
      });
    }
    return took;
  };
  const ping = (id) => on(id, (c) => c.ping());

  it('still knows who the others are once its log is compacted past them', async () => {
    start(1, 8); await serving(1);
    start(2, 8, true); await serving(2);
    start(3, 8, true); await serving(3);
    await insertAny([1, 2, 3], 40, 'before');
    await until('every member compacts and catches up', async () => {
      const all = await Promise.all([1, 2, 3].map(ping));
      return all.every((s) => s.base > 10 && s.applied === all[0].applied);
    });
    for (const id of [1, 2, 3]) await stop(id);

    // One of three. It used to come back as a cluster of one, elect itself
    // on the spot and acknowledge this, which the other two never saw.
    start(1, 8); await serving(1);
    await sleep(1500);
    await expect(insert(1, 1, 'alone')).rejects.toThrow();

    // Two of three are a cluster again, and it is the same one.
    start(2, 8); await serving(2);
    const took = await insertAny([1, 2], 1, 'pair');
    // A read has to find a quorum too, and on a busy machine may be told to
    // come back.
    let held = [];
    await until('a leader reads them back', async () => {
      for (const id of [took, 1, 2]) {
        try {
          held = await on(id, (c) => c.db('t').collection('c').find({ tag: 'before' }).toArray());
          return true;
        } catch { /* not this one, or not yet */ }
      }
      return false;
    });
    expect(new Set(held.map((d) => d.i)).size).toBe(40);
  }, 60000);

  it('is not a cluster of one because it was still catching up', async () => {
    start(1, 0); await serving(1);
    await insertAny([1], 100, 'theirs');
    const two = start(2, 0, true);
    await new Promise((resolve) => {
      const watch = () => {
        if (!two.log.includes('serving')) return;
        two.stderr.off('data', watch);
        two.once('exit', resolve);          // or the next one finds its port taken
        two.kill('SIGKILL');
      };
      two.stderr.on('data', watch);
    });
    // Its log may not hold the entry that names it yet, and there is nobody
    // to ask. It used to elect itself and acknowledge this.
    procs.get(1).kill('SIGSTOP');
    start(2, 0); await serving(2);
    await sleep(1000);
    await expect(insert(2, 1, 'alone')).rejects.toThrow();
    procs.get(1).kill('SIGCONT');
    await until('it catches up as the member it is', async () => {
      const [a, b] = await Promise.all([ping(1), ping(2)]);
      return b.applied > 0 && b.applied === a.applied;
    });
  }, 60000);

  it('speaks to its learner when it is the only voter', async () => {
    start(1, 0); await serving(1);
    await insert(1, 30, 'a');
    // Stopped the instant it is admitted: a learner, not yet promoted.
    const two = start(2, 0, true);
    await new Promise((resolve) => {
      const watch = () => {
        if (!two.log.includes('admitted')) return;
        two.stderr.off('data', watch);      // once: what it says later must not stop it again
        two.kill('SIGSTOP');
        resolve();
      };
      two.stderr.on('data', watch);
    });
    await stop(1);
    start(1, 0); await serving(1);
    two.kill('SIGCONT');
    // It used to wait for ever on an answer to a request it had thrown away.
    await until('the learner catches up', async () => {
      const [a, b] = await Promise.all([ping(1), ping(2)]);
      return b.applied > 0 && b.applied === a.applied;
    });
  }, 60000);
});
