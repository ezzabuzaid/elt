import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import { sqliteFailureType } from './index.ts';

// What a statement threw.
function thrown(statement: () => unknown): unknown {
  try {
    statement();
  } catch (error) {
    return error;
  }
  assert.fail('the statement ran');
}

test('elt-sqlite calls a file that another connection keeps busy transient, and a table that is not there system', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-failure-');
  const path = join(scratch.path, 'data.sqlite');
  using holder = open(path);
  using writer = open(path, { timeout: 0 });
  holder.exec('CREATE TABLE notes (id TEXT PRIMARY KEY)');
  holder.exec('BEGIN IMMEDIATE');

  const busy = thrown(() => writer.exec('BEGIN IMMEDIATE'));
  const missing = thrown(() => writer.prepare('SELECT * FROM notez').all());
  holder.exec('ROLLBACK');

  assert.deepEqual(
    [busy, missing].map((error) => [
      Error.isError(error) && 'errstr' in error ? error.errstr : String(error),
      sqliteFailureType(error),
    ]),
    [
      ['database is locked', 'transient'],
      ['SQL logic error', 'system'],
    ],
  );
});

test('elt-sqlite calls a table that a statement of the same connection still reads, which that connection drops, system', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-failure-');
  using database = open(join(scratch.path, 'data.sqlite'));
  database.exec('CREATE TABLE notes (id TEXT PRIMARY KEY)');
  database.exec("INSERT INTO notes VALUES ('a'), ('b')");
  const reading = database.prepare('SELECT id FROM notes').iterate();
  reading.next();

  const locked = thrown(() => database.exec('DROP TABLE notes'));
  reading.return?.();

  assert.deepEqual(
    [
      Error.isError(locked) && 'errstr' in locked
        ? locked.errstr
        : String(locked),
      sqliteFailureType(locked),
    ],
    ['database table is locked', 'system'],
  );
});
