/**
 * The S3 backup agent (src/db-backup.js): a real nisaba-server on one
 * side, an object store in a Map on the other (test/helpers/memory-s3.js,
 * whose header says why it is not MinIO any more).
 *
 * WHAT THESE PROVE is the agent's own rules, which are about snapshots
 * rather than about S3: a shipped generation is byte-identical to the
 * member's on-disk generation, the manifest commits it LAST, re-shipping
 * is a no-op, retention prunes manifest-first, the per-member prefix
 * guard refuses a mixed prefix, and watch ships on the member's own
 * entries-driven cadence.
 *
 * They used to need MinIO, and so on an ordinary run proved none of it.
 * Now they need only the native server binary
 * (./build/build-server.sh --native). The things that genuinely require
 * a real store — signing, paging, multipart, 503s, a socket that goes
 * quiet — are tested against the real client, which lives in the
 * consumer that owns it (nisaba-web's test/s3-client.test.js).
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach } from 'vitest';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { connectServer } from '../src/db-server-client.js';
import { memoryS3 } from './helpers/memory-s3.js';
import {
  BackupAgent, restoreFromS3, shipGenerationFromDir, verifyManifestBytes, crc32,
  SNAP_PREFIX as BACKUP_SNAP_PREFIX
} from '../src/db-backup.js';
import { portAllocator } from './helpers/ports.js';

const NATIVE = process.env.NISABA_SERVER_BIN || 'build/lib/nisaba-server';
const haveNative = fs.existsSync(NATIVE);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const nextPort = portAllocator('db.backup');


describe.skipIf(!haveNative)('the backup agent: nisaba-server to an object store', () => {
  const port = nextPort();
    let proc = null;
  let dir = null;
  let client = null;
  let s3 = null;
  let agent = null;

  beforeAll(async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-backup-'));
    proc = spawn(path.resolve(NATIVE),
      ['--port', String(port), '--raft', '1', '--snapshot-entries', '8'],
      { cwd: dir, stdio: ['ignore', 'pipe', 'pipe'] });
    for (let i = 0; i < 100 && !client; i++) {
      client = await connectServer(`127.0.0.1:${port}`).catch(() => null);
      if (!client) await sleep(100);
    }
    if (!client) throw new Error('nisaba-server never started');
    s3 = memoryS3();
    agent = new BackupAgent({ client, s3, instance: 'ci', member: `127.0.0.1:${port}` });
    return async () => {
      await client.close().catch(() => {});
      proc.kill();
      await new Promise((r) => proc.once('exit', r));
      fs.rmSync(dir, { recursive: true, force: true });
    };
  }, 60000);

  it('ships nothing when the member has no committed generation', async () => {
    expect(await agent.shipLatest()).toEqual({ shipped: false, absent: true });
  });

  it('ships the generation byte-identically, manifest last; re-shipping is a no-op', async () => {
    const users = client.db('appa').collection('users');
    for (let i = 0; i < 5; i++) await users.insertOne({ n: i });
    await client.db('appb').collection('things').insertOne({ n: 42 });

    const r = await agent.once({ keep: null });
    expect(r.shipped).toBe(true);
    expect(r.gen).toBe(1);

    // What landed in S3 is exactly the member's on-disk generation --
    // manifest FILE included, byte-identical, CRC trailer and all.
    const manifestBytes = await s3.getObject('ci/gen-1/manifest.bj');
    expect(manifestBytes.equals(
      fs.readFileSync(path.join(dir, `${BACKUP_SNAP_PREFIX}-1.manifest.bj`)))).toBe(true);
    const manifest = verifyManifestBytes(manifestBytes);
    expect(manifest.lastIncludedIndex).toBe(r.boundary);
    // The agent's own facts ride as metadata, never in the bytes.
    const head = await s3.headObject('ci/gen-1/manifest.bj');
    expect(head.metadata.member).toBe(`127.0.0.1:${port}`);
    expect(head.metadata.gen).toBe('1');
    expect(manifest.config.live.every((f) => f.name.includes('/'))).toBe(true);
    for (const f of manifest.files) {
      const shipped = await s3.getObject(`ci/gen-1/${f.role}.bj`);
      const disk = fs.readFileSync(path.join(dir, f.name));
      expect(shipped.equals(disk)).toBe(true);
      expect(crc32(shipped)).toBe(f.crc);
    }
    // The whole listing is the files plus the manifest -- nothing else.
    const { keys } = await s3.list('ci/gen-1/');
    expect(keys.length).toBe(manifest.files.length + 1);

    // Same generation again: recognized, not re-uploaded.
    expect((await agent.shipLatest()).shipped).toBe(false);
  }, 60000);

  it('a new generation ships and retention prunes the old, manifest first', async () => {
    await client.db('appa').collection('users').insertOne({ n: 99 });
    const r = await agent.once({ keep: 1 });
    expect(r.shipped).toBe(true);
    expect(r.gen).toBe(2);

    expect(await s3.headObject('ci/gen-2/manifest.bj')).not.toBeNull();
    expect(await s3.headObject('ci/gen-1/manifest.bj')).toBeNull();
    expect((await s3.list('ci/gen-1/')).keys.length).toBe(0);
  }, 60000);

  it('a prefix that belongs to another member refuses the run', async () => {
    const impostor = new BackupAgent({
      client, s3, instance: 'ci', member: 'somewhere.else:8097'
    });
    await expect(impostor.shipLatest()).rejects.toThrow(/belongs to member|holds generations from member/);
  });

  it('watch ships on the member\'s own entries-driven cadence', async () => {
    const abort = new AbortController();
    const done = agent.watch({ pollMs: 150, keep: 2, signal: abort.signal });
    try {
      // Push the member past --snapshot-entries 8: it snapshots itself,
      // base moves, and the watcher must notice and ship gen 3 with no
      // explicit snapshot from anyone.
      const users = client.db('appa').collection('users');
      for (let i = 0; i < 12; i++) await users.insertOne({ w: i });
      const until = Date.now() + 20_000;
      let manifest = null;
      while (!manifest && Date.now() < until) {
        manifest = await s3.headObject('ci/gen-3/manifest.bj');
        if (!manifest) await sleep(200);
      }
      expect(manifest).not.toBeNull();
      // Retention rode along: gen 1 (already pruned) and now gen 2 fall
      // outside --keep 2? No: keep 2 holds {3, 2}. Gen 2 survives.
      expect(await s3.headObject('ci/gen-2/manifest.bj')).not.toBeNull();
    } finally {
      abort.abort();
      await done;
    }
  }, 60000);
});

describe.skipIf(!haveNative)('the restore half: S3 back to a serving member', () => {
  const port = nextPort();
  let srcProc = null;
  let srcDir = null;
  let client = null;
  let s3 = null;
  let counts = null;   // the live truth the restore must reproduce

  const startAt = async (dir, p, args = ['--raft', '1']) => {
    const proc = spawn(path.resolve(NATIVE),
      ['--port', String(p), ...args],
      { cwd: dir, stdio: ['ignore', 'pipe', 'pipe'] });
    let stderr = '';
    proc.stderr.on('data', (c) => { stderr += c; });
    let c = null;
    for (let i = 0; i < 100 && !c; i++) {
      c = await connectServer(`127.0.0.1:${p}`).catch(() => null);
      if (!c) await sleep(100);
    }
    if (!c) { proc.kill(); throw new Error(`server never started: ${stderr}`); }
    return { proc, client: c, errors: () => stderr };
  };

  beforeAll(async () => {
    srcDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-restore-src-'));
    ({ proc: srcProc, client } = await startAt(srcDir, port));
    s3 = memoryS3();

    const users = client.db('appa').collection('users');
    for (let i = 0; i < 7; i++) await users.insertOne({ n: i });
    await client.db('appb').collection('things').insertOne({ n: 42 });
    const agent = new BackupAgent({ client, s3, instance: 'dr', member: `127.0.0.1:${port}` });
    await agent.once();
    counts = { appa: 7, appb: 1 };

    return async () => {
      await client.close().catch(() => {});
      srcProc.kill();
      await new Promise((r) => srcProc.once('exit', r));
      fs.rmSync(srcDir, { recursive: true, force: true });
    };
  }, 60000);

  it('the canonical prefix has one spelling across agent and C server', async () => {
    expect(BACKUP_SNAP_PREFIX).toBe('__snap__');
    const replica = fs.readFileSync('server/replica.c', 'utf8');
    expect(replica).toMatch(/#define\s+REPLICA_SNAP_PREFIX\s+"__snap__"/);
  });

  it('a restored root boots, adopts, serves the data, and takes writes', async () => {
    const into = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-restore-dst-')) + '/root';
    const r = await restoreFromS3({ s3, instance: 'dr', into });
    expect(r.gen).toBe(1);
    expect(r.lastIncludedIndex).toBeGreaterThan(0);

    // The restored directory is exactly the snapstore shape: the
    // generation's files and the manifest, nothing else.
    const names = fs.readdirSync(into).sort();
    expect(names).toContain(`${BACKUP_SNAP_PREFIX}-1.manifest.bj`);
    expect(names.length).toBe(r.files + 1);

    const dst = await startAt(into, port + 1);
    try {
      expect(dst.errors()).toMatch(/restoring snapshot at index/);
      expect(await dst.client.db('appa').collection('users').countDocuments({})).toBe(counts.appa);
      expect(await dst.client.db('appb').collection('things').countDocuments({})).toBe(counts.appb);
      // A new life: it takes writes of its own.
      await dst.client.db('appa').collection('users').insertOne({ fresh: true });
      expect(await dst.client.db('appa').collection('users').countDocuments({})).toBe(counts.appa + 1);
    } finally {
      await dst.client.close().catch(() => {});
      dst.proc.kill();
      await new Promise((res) => dst.proc.once('exit', res));
    }
    fs.rmSync(path.dirname(into), { recursive: true, force: true });
  }, 60000);

  /*
   * A snapshot names the cluster it was taken in. Those members are not who
   * the restored copy is: going by them, it waited for votes that could not
   * come, or found that it was not one of them.
   */
  describe('is a new cluster, whatever cluster the backup was taken in', () => {
    const base = nextPort(60);
    let running = [];
    let tmp = null;
    beforeEach(() => { tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-restore-new-')); });
    const stop = async (m) => {
      await m.client.close().catch(() => {});
      if (m.proc.exitCode === null && m.proc.signalCode === null) {
        const gone = new Promise((r) => m.proc.once('exit', r));
        m.proc.kill('SIGKILL');
        await gone;
      }
      running = running.filter((x) => x !== m);
    };
    afterEach(async () => {
      for (const m of running) await stop(m);
      fs.rmSync(tmp, { recursive: true, force: true });
    });
    const up = async (dir, p, args) => {
      fs.mkdirSync(dir, { recursive: true });
      const m = await startAt(dir, p, args);
      running.push(m);
      return m;
    };
    const until = async (what, fn) => {
      for (const end = Date.now() + 10000; ;) {
        const got = await fn();
        if (got) return got;
        if (Date.now() > end) throw new Error(`never happened: ${what}`);
        await sleep(50);
      }
    };
    const leads = (m) => until('it leads', async () => (await m.client.ping()).role === 'leader');
    const things = (m) => m.client.db('app').collection('things');
    const backUp = async (m, port) => {
      const s3 = memoryS3();
      await new BackupAgent({ client: m.client, s3, instance: 'x', member: `127.0.0.1:${port}` }).once();
      return s3;
    };

    it('under an id the backup has never heard of, across restarts', async () => {
      const into = path.join(tmp, 'new');
      await restoreFromS3({ s3, instance: 'dr', into });
      for (let round = 0; round < 3; round++) {
        const m = await up(into, base, ['--raft', '7']);
        expect(/starting a new cluster from it/.test(m.errors())).toBe(round === 0);
        await leads(m);
        const users = m.client.db('appa').collection('users');
        expect(await users.countDocuments({})).toBe(counts.appa + round);
        await users.insertOne({ round });
        await stop(m);
      }
    }, 60000);

    it('from one member of three, and grows back under the ids it had', async () => {
      const args = (n) => ['--raft', String(n), '--raft-port', String(base + 10 + n),
        ...[1, 2, 3].filter((o) => o !== n).flatMap((o) => ['--peer', `${o}@127.0.0.1:${base + 10 + o}`])];
      const old = [];
      for (const n of [1, 2, 3]) old.push(await up(path.join(tmp, `old${n}`), base + n, args(n)));
      const findLeader = () => until('a leader', async () => {
        for (const m of old) if ((await m.client.ping()).role === 'leader') return m;
        return null;
      });
      /* On a slow machine the lead can move between the two. */
      for (let n = 0; n < 5; n++)
        await until('a write', async () => things(await findLeader()).insertOne({ n })
          .catch((e) => { if (/safe to retry|not the leader/.test(e.message)) return null; throw e; }));
      const leader = await findLeader();
      await leader.client.snapshot();
      const copy = await backUp(leader, base + 1 + old.indexOf(leader));
      for (const m of old) await stop(m);

      const into = path.join(tmp, 'one');
      await restoreFromS3({ s3: copy, instance: 'x', into });
      const alone = ['--raft', '1', '--raft-port', String(base + 21), '--snapshot-entries', '0'];
      let one = await up(into, base + 5, alone);
      await leads(one);
      await stop(one);
      one = await up(into, base + 5, alone);
      await leads(one);
      await things(one).insertOne({ n: 5 });

      for (const n of [2, 3]) {
        const m = await up(path.join(tmp, `new${n}`), base + 5 + n,
          ['--raft', String(n), '--raft-port', String(base + 20 + n), '--join', `127.0.0.1:${base + 21}`]);
        await until(`member ${n} catches up`, async () =>
          await things(m).countDocuments({}, { stale: true }).catch(() => 0) === 6);
      }
      expect(await things(one).countDocuments({})).toBe(6);
    }, 90000);
  });

  it('refuses a non-empty directory: restore never merges', async () => {
    const into = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-restore-full-'));
    fs.writeFileSync(path.join(into, 'somebody-elses.txt'), 'data');
    await expect(restoreFromS3({ s3, instance: 'dr', into }))
      .rejects.toThrow(/not empty/);
    fs.rmSync(into, { recursive: true, force: true });
  });

  it('an interrupted restore is the crashed-attempt shape: swept at boot, never adopted', async () => {
    // Everything but the manifest -- exactly what a crash mid-download
    // leaves, because the manifest is written last.
    const into = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-restore-torn-')) + '/root';
    fs.mkdirSync(into);
    const manifest = verifyManifestBytes(await s3.getObject('dr/gen-1/manifest.bj'));
    for (const f of manifest.files) {
      fs.writeFileSync(path.join(into, f.name), await s3.getObject(`dr/gen-1/${f.role}.bj`));
    }

    const dst = await startAt(into, port + 2);
    try {
      // No manifest: the generation never existed. The server boots
      // EMPTY and the store's own sweep removes the orphaned files.
      expect(await dst.client.listDatabases()).toEqual([]);
      expect(fs.readdirSync(into).filter((n) => n.startsWith(`${BACKUP_SNAP_PREFIX}-`)).length).toBe(0);
    } finally {
      await dst.client.close().catch(() => {});
      dst.proc.kill();
      await new Promise((res) => dst.proc.once('exit', res));
    }
    fs.rmSync(path.dirname(into), { recursive: true, force: true });
  }, 60000);
});

/*
 * A server that is not running has nobody to ask for its snapshot, but the
 * snapshot is on its disk: shipGenerationFromDir takes it from there, and it
 * is the same artifact.
 */
describe.skipIf(!haveNative)('a stopped server, backed up from its directory', () => {
  const boot = async (dir) => {
    const port = nextPort();
    const proc = spawn(path.resolve(NATIVE), ['--port', String(port), '--raft', '1'],
      { cwd: dir, stdio: ['ignore', 'pipe', 'pipe'] });
    const s = { stderr: '' };
    proc.stderr.on('data', (c) => { s.stderr += c; });
    for (let i = 0; i < 100 && !s.client; i++) {
      s.client = await connectServer(`127.0.0.1:${port}`).catch(() => null);
      if (!s.client) await sleep(100);
    }
    s.stop = async () => {
      await s.client?.close().catch(() => {});
      proc.kill();
      if (proc.exitCode === null && proc.signalCode === null) await new Promise((r) => proc.once('exit', r));
    };
    return s;
  };

  it('ships once, and restores into another server', async () => {
    const s3 = memoryS3();
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'nisaba-from-dir-'));
    const src = path.join(root, 'src'), dst = path.join(root, 'dst');
    fs.mkdirSync(src);
    let s = await boot(src);
    try {
      for (let i = 0; i < 6; i++) await s.client.db('dbx').collection('users').insertOne({ i });
      await s.client.db('dby').collection('things').insertOne({ n: 7 });
      await s.client.snapshot();
      await s.stop();

      const from = { dir: src, s3, instance: 'dir', member: 'stopped' };
      expect((await shipGenerationFromDir(from)).shipped).toBe(true);
      expect((await shipGenerationFromDir(from)).shipped).toBe(false);

      await restoreFromS3({ s3, instance: 'dir', into: dst });
      s = await boot(dst);
      expect(s.stderr).toMatch(/restoring snapshot at index/);
      expect(await s.client.db('dbx').collection('users').countDocuments({})).toBe(6);
      expect(await s.client.db('dby').collection('things').countDocuments({})).toBe(1);
      await s.client.db('dbx').collection('users').insertOne({ after: true });
      expect(await s.client.db('dbx').collection('users').countDocuments({})).toBe(7);
    } finally {
      await s.stop();
      fs.rmSync(root, { recursive: true, force: true });
    }
  }, 60000);
});
