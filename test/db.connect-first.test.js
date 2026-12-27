/**
 * connect() as the first thing a program does.
 *
 * README.md promises that no ready() call is needed before connect(). Every
 * other suite awaits ready() in a beforeAll, so none of them can notice when
 * that stops being true -- and it did, when the catalog's file name moved
 * into C: Db.open() asked the module for it before anything had loaded the
 * module. This file must therefore never call ready(), and holds one test,
 * because the first connect() is the only one that can fail this way.
 */
import { it, expect } from 'vitest';
import { connect, MemoryStorageProvider } from '../src/db.js';

it('connect() loads the WASM module itself, and an integer past 2^53 round-trips', async () => {
  const db = await connect(new MemoryStorageProvider());
  const docs = await db.collection('docs');
  await docs.insertOne({ title: 'Fine', big: 9007199254740992 });
  expect(await docs.find({ title: 'Fine' }).toArray()).toMatchObject([{ title: 'Fine', big: 9007199254740992 }]);
  await db.close();
});
