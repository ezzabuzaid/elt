import assert from 'node:assert/strict';
import { ChildProcess } from 'node:child_process';
import diagnosticsChannel from 'node:diagnostics_channel';
import { test } from 'node:test';

import { appRunning } from './index.ts';

// The processes this process starts until it is disposed, as Node publishes
// each one on its built-in child_process channel. The tests of a file run at
// the same time, so a test counts only the processes that name its own
// bundle identifiers.
function processStarts() {
  const started: ChildProcess[] = [];
  const record = (message: unknown) => {
    assert.ok(
      message instanceof Object &&
        'process' in message &&
        message.process instanceof ChildProcess,
    );
    started.push(message.process);
  };
  diagnosticsChannel.subscribe('child_process', record);
  return {
    naming: (bundle: string) =>
      started.filter(({ spawnargs }) => spawnargs.includes(bundle)).length,
    [Symbol.dispose]: () =>
      diagnosticsChannel.unsubscribe('child_process', record),
  };
}

test('an app that runs, as Finder always does while someone is logged in, reads as running', async () => {
  const running = await appRunning('com.apple.finder');

  assert.equal(running, true);
});

test('an app that is not running reads as not running', async () => {
  const running = await appRunning('com.example.no-such-app');

  assert.equal(running, false);
});

test('callers that ask about one app at once share one process', async () => {
  using starts = processStarts();
  const bundle = 'com.example.asked-at-once';

  const answers = await Promise.all(
    Array.from({ length: 10 }, () => appRunning(bundle)),
  );

  assert.deepEqual(answers, Array(10).fill(false));
  assert.equal(starts.naming(bundle), 1);
});

test('a caller that asks after the last answer reads again, so it sees a launch or a quit since', async () => {
  using starts = processStarts();
  const bundle = 'com.example.asked-twice';

  await appRunning(bundle);
  await appRunning(bundle);

  assert.equal(starts.naming(bundle), 2);
});

test('callers that ask about different apps at once read each app', async () => {
  using starts = processStarts();
  const first = 'com.example.first-of-two';
  const second = 'com.example.second-of-two';

  await Promise.all([appRunning(first), appRunning(second)]);

  assert.deepEqual([starts.naming(first), starts.naming(second)], [1, 1]);
});
