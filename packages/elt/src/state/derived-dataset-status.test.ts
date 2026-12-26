import assert from 'node:assert/strict';
import { test } from 'node:test';

import { type DerivedStatusRow, recordedDerivedStatuses } from '../index.ts';

const row: DerivedStatusRow = {
  dataset: 'lengths',
  kind: 'view',
  state: 'current',
  asOf: '2026-10-01T00:00:00.000Z',
  error: null,
  skippedBy: null,
  inputs: null,
  computed: null,
  empty: null,
  failed: null,
  pending: null,
  rule: null,
  relationExists: true,
};

test('a view has no counts and no rule, and only a status that failed has an error text', () => {
  const [current, failed] = recordedDerivedStatuses([
    row,
    { ...row, state: 'failed', error: 'no such column' },
  ]).datasets;

  assert.strictEqual(current?.kind, 'view');
  assert.strictEqual(current.state, 'current');
  // @ts-expect-error -- a view has no counts
  assert.equal(current.inputs, undefined);
  // @ts-expect-error -- a view has no rule
  assert.equal(current.rule, undefined);
  // @ts-expect-error -- the error of a current dataset is null
  assert.throws(() => current.error.length, TypeError);
  assert.strictEqual(failed?.state, 'failed');
  assert.equal(failed.error.length, 'no such column'.length);
});

test('the counts of a computed dataset are absent until a refresh counted them, so its type gives them only once they are known', () => {
  const [waiting] = recordedDerivedStatuses([
    { ...row, kind: 'computed', state: 'waiting' },
  ]).datasets;

  assert.strictEqual(waiting?.kind, 'computed');
  // @ts-expect-error -- a computed dataset that waits can have no counts
  assert.equal(waiting.inputs, undefined);
  assert.equal('inputs' in waiting, false);
});

test('statuses are complete only when there is a dataset and each one is complete, so no rows, and a row whose relation is gone, are not complete', () => {
  const gone = { ...row, relationExists: false };
  const waiting = { ...row, state: 'waiting' };

  assert.deepEqual(recordedDerivedStatuses([]), {
    complete: false,
    datasets: [],
  });
  assert.deepEqual(recordedDerivedStatuses([gone]), {
    complete: false,
    datasets: [],
  });
  assert.deepEqual(
    [[row], [row, row], [row, waiting]].map(
      (rows) => recordedDerivedStatuses(rows).complete,
    ),
    [true, true, false],
  );
});
