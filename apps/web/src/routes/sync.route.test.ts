import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';

test('two Clears at the same time that fail both answer 500 with the reason', async () => {
  // Arrange: a server with a folder of its own, whose articles file then loses
  // a table that a Clear checks for.
  await using config = await new TemporaryFiles().directory('elt-web-');
  const server = `
    import { serve } from '@hono/node-server';
    import app from '../app.ts';
    serve({ fetch: app.fetch, hostname: '127.0.0.1', port: 0 }, ({ port }) =>
      console.log('http://127.0.0.1:' + port),
    );
  `;
  await using running = await new Command(
    process.execPath,
    ['--input-type=module', '-e', server],
    {
      cwd: import.meta.dirname,
      env: { ...process.env, XDG_CONFIG_HOME: config.path },
      clock: globalThis,
    },
  ).start({ stdin: 'ignore', stderr: 'inherit', ready: { line: /^http:/ } });
  const saved = await fetch(`${running.readyLine}/api/settings`, {
    method: 'PUT',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ inputs: ['https://example.com/'], include: [] }),
  });
  assert.equal(saved.status, 200);
  {
    using database = open(join(config.path, 'elt/web/articles.sqlite'));
    database.exec('DROP TABLE "_elt_writers"');
  }

  // Act: the second Clear joins the first.
  const clear = async () => {
    const response = await fetch(`${running.readyLine}/api/clear`, {
      method: 'POST',
    });
    return { status: response.status, body: await response.text() };
  };
  const [first, second] = await Promise.all([clear(), clear()]);

  // Assert: the one that joined answers what the one that ran answers.
  assert.equal(first.status, 500);
  assert.match(first.body, /_elt_writers \(table\) is missing/);
  assert.deepEqual(second, first);
});
