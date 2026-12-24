import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';

import { IndexedDBFormatError, readIndexedDB } from './index.ts';
import {
  BlinkHostObject,
  IndexedDBWriter,
} from './testing/indexeddb-writer.ts';

test('a Blob in a record reads back with its bytes and type', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-idb-');
  const directory = join(
    scratch.path,
    'https_teams.microsoft.com_0.indexeddb.leveldb',
  );
  await new IndexedDBWriter(directory).save([
    {
      database: 'app-definition-images',
      objectStore: 'app-ams-images',
      key: 'c9f315b9',
      value: {
        appId: 'c9f315b9',
        icon: new Blob(['the small icon'], { type: 'image/png' }),
        imageBlob: new Blob(['the full-size image'], { type: 'image/jpeg' }),
      },
    },
  ]);

  const [database] = await readIndexedDB(directory);
  const [record] = (await database?.objectStores[0]?.records()) ?? [];
  assert.ok(record?.value instanceof Object);
  const value = new Map<string, unknown>(Object.entries(record.value));
  const icon = value.get('icon');
  const image = value.get('imageBlob');

  assert.ok(icon instanceof Blob);
  assert.equal(icon.type, 'image/png');
  assert.equal(await icon.text(), 'the small icon');
  assert.ok(image instanceof Blob);
  assert.equal(image.type, 'image/jpeg');
  assert.equal(await image.text(), 'the full-size image');
});

test('a File in a record reads back with its name, last change, bytes and type', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-idb-');
  const directory = join(
    scratch.path,
    'https_teams.microsoft.com_0.indexeddb.leveldb',
  );
  const lastModified = Date.parse('2026-11-30T15:22:56.845Z');
  await new IndexedDBWriter(directory).save([
    {
      database: 'drafts',
      objectStore: 'attachments',
      key: 'draft-1',
      value: {
        draft: 'draft-1',
        attachment: new File(['the quarterly plan'], 'plan.txt', {
          type: 'text/plain',
          lastModified,
        }),
      },
    },
  ]);

  const [database] = await readIndexedDB(directory);
  const [record] = (await database?.objectStores[0]?.records()) ?? [];
  assert.ok(record?.value instanceof Object);
  const value = new Map<string, unknown>(Object.entries(record.value));
  const attachment = value.get('attachment');

  assert.ok(attachment instanceof File);
  assert.equal(attachment.name, 'plan.txt');
  assert.equal(attachment.lastModified, lastModified);
  assert.equal(attachment.type, 'text/plain');
  assert.equal(await attachment.text(), 'the quarterly plan');
});

test('a Blink object that is no Blob or File fails the read of its store alone, and names its tag', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-idb-');
  const directory = join(
    scratch.path,
    'https_teams.microsoft.com_0.indexeddb.leveldb',
  );
  await new IndexedDBWriter(directory).save([
    {
      database: 'canvas',
      objectStore: 'captions',
      key: 'thumbnail-1',
      value: { caption: 'the first thumbnail' },
    },
    {
      database: 'canvas',
      objectStore: 'thumbnails',
      key: 'thumbnail-1',
      // An ImageData's own bytes stand after its tag; the read refuses the
      // tag before it, so these stand in for any.
      value: {
        name: 'thumbnail-1',
        pixels: new BlinkHostObject('#', Buffer.of(0x00, 0x01, 0x01, 0x04)),
      },
    },
  ]);

  const [database] = await readIndexedDB(directory);
  const stores = new Map(
    (database?.objectStores ?? []).map((store) => [store.name, store]),
  );

  assert.deepEqual(await stores.get('captions')?.records(), [
    { key: 'thumbnail-1', value: { caption: 'the first thumbnail' } },
  ]);
  await assert.rejects(
    async () => stores.get('thumbnails')?.records(),
    (error) => {
      assert.ok(error instanceof IndexedDBFormatError);
      assert.match(error.message, /Blink host object tag '#'/);
      return true;
    },
  );
});

test('a value in a V8 format newer than this reader reads fails the read of its store', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-idb-');
  const directory = join(
    scratch.path,
    'https_teams.microsoft.com_0.indexeddb.leveldb',
  );
  await new IndexedDBWriter(directory).save([
    {
      database: 'drafts',
      objectStore: 'attachments',
      key: 'draft-1',
      value: { draft: 'draft-1' },
      version: 17,
    },
  ]);

  const [database] = await readIndexedDB(directory);

  await assert.rejects(
    async () => database?.objectStores[0]?.records(),
    (error) => {
      assert.ok(error instanceof IndexedDBFormatError);
      assert.match(error.message, /format version 17 is outside 13 to 16/);
      return true;
    },
  );
});

test('a Blob in a value that Blink moved to a blob file of its own reads back with its bytes and type', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-idb-');
  const directory = join(
    scratch.path,
    'https_app.slack.com_0.indexeddb.leveldb',
  );
  await new IndexedDBWriter(directory).save([
    {
      database: 'reduxPersistence',
      objectStore: 'reduxPersistenceStore',
      key: 'persist:slack-client-T1-U1',
      form: 'blob',
      value: {
        avatar: new Blob(['the avatar'], { type: 'image/png' }),
        draft: new Blob(['the draft'], { type: 'text/plain' }),
      },
    },
  ]);

  const [database] = await readIndexedDB(directory);
  const [record] = (await database?.objectStores[0]?.records()) ?? [];
  assert.ok(record?.value instanceof Object);
  const value = new Map<string, unknown>(Object.entries(record.value));
  const avatar = value.get('avatar');
  const draft = value.get('draft');

  assert.ok(avatar instanceof Blob);
  assert.equal(avatar.type, 'image/png');
  assert.equal(await avatar.text(), 'the avatar');
  assert.ok(draft instanceof Blob);
  assert.equal(draft.type, 'text/plain');
  assert.equal(await draft.text(), 'the draft');
});
