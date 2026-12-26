import assert from 'node:assert/strict';
import { mkdir, utimes } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';

import { StoreUnavailableError, WhatsApp } from './index.ts';

// A store as WhatsApp leaves it, last written at a time in seconds since the
// epoch; a reader reads it later.
async function writtenAt(path: string, time: number) {
  await mkdir(dirname(path), { recursive: true });
  open(path, { journal: new RollbackJournal() }).close();
  await utimes(path, time + 100_000, time);
}

test('WhatsApp last wrote when it last wrote any of its stores, whatever its notification extension wrote later', async () => {
  await using container = await new TemporaryFiles().directory('whatsapp-');
  await writtenAt(join(container.path, 'ChatStorage.sqlite'), 1_800_000_000);
  await writtenAt(
    join(container.path, 'statusDB/Status.sqlite'),
    1_800_000_060,
  );
  // The notification extension writes this store while the app is closed.
  await writtenAt(join(container.path, 'LocalKeyValue.sqlite'), 1_800_000_900);

  const written = new WhatsApp(container.path).lastWrite();

  assert.equal(written.getTime(), 1_800_000_060_000);
});

test('a WhatsApp that has created no store is unavailable, not a time', async () => {
  await using container = await new TemporaryFiles().directory('whatsapp-');

  assert.throws(
    () => new WhatsApp(container.path).lastWrite(),
    StoreUnavailableError,
  );
});
