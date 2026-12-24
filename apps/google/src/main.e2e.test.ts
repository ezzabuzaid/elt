import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { test } from 'node:test';

const entry = join(import.meta.dirname, '../dist/main.js');

test('without an OAuth client the app names the variables to set and exits 1', () => {
  const env = Object.fromEntries(
    Object.entries(process.env).filter(
      ([name]) =>
        name !== 'GOOGLE_OAUTH_CLIENT_ID' &&
        name !== 'GOOGLE_OAUTH_CLIENT_SECRET',
    ),
  );

  const { status, stderr } = spawnSync(process.execPath, [entry], {
    env,
    encoding: 'utf8',
  });

  assert.equal(status, 1);
  assert.match(stderr, /Set GOOGLE_OAUTH_CLIENT_ID/);
});
