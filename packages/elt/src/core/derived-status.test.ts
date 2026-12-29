import assert from 'node:assert/strict';
import { test } from 'node:test';

import { DerivedStatus, EscalatedFailure, TakenError } from '../index.ts';

// A derived_status that keeps what it writes.
class KeptStatus extends DerivedStatus {
  readonly written: Readonly<Record<string, string | number | null>>[] = [];

  protected override async write(
    values: Readonly<Record<string, string | number | null>>,
  ): Promise<void> {
    this.written.push(values);
  }
}

test('record writes an ordinary failure of a refresh as failed, with its message, and rejects with the same error', async () => {
  const status = new KeptStatus(globalThis);
  const failure = new Error('the model is unreachable');

  await assert.rejects(
    status.record(() => Promise.reject(failure), { signal: undefined }),
    (error) => error === failure,
  );

  assert.deepEqual(status.written, [
    {
      state: 'failed',
      refreshing_since: null,
      error: 'the model is unreachable',
      skipped_by: null,
    },
  ]);
});

test('record writes nothing for an escalated failure, and rejects with the same error', async () => {
  const status = new KeptStatus(globalThis);
  const failure = new EscalatedFailure(new Error('newer code is out'));

  await assert.rejects(
    status.record(() => Promise.reject(failure), { signal: undefined }),
    (error) => error === failure,
  );

  assert.deepEqual(status.written, []);
});

test('record writes nothing for a dataset that a later run took, and rejects with the same error', async () => {
  const status = new KeptStatus(globalThis);
  const failure = new TakenError('lengths', 'lengths', 'config');

  await assert.rejects(
    status.record(() => Promise.reject(failure), { signal: undefined }),
    (error) => error === failure,
  );

  assert.deepEqual(status.written, []);
});

test('record writes nothing for a refresh that rejects after its signal aborted, and rejects with the same error', async () => {
  const status = new KeptStatus(globalThis);
  const failure = new Error('the read was cut');

  await assert.rejects(
    status.record(() => Promise.reject(failure), {
      signal: AbortSignal.abort(),
    }),
    (error) => error === failure,
  );

  assert.deepEqual(status.written, []);
});
