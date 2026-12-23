import assert from 'node:assert/strict';

import { test } from '@zukhruf/parameterized-test';

import { RowRule } from '../index.ts';

const length = {
  length: { type: 'integer', description: 'The length of the text.' },
} as const;

const refusals = [
  {
    holds: 'NULL',
    row: { id: null, text: 'a' },
    message: 'The rule reads the column id as integer, and the row has NULL',
  },
  {
    holds: 'no such column',
    row: { id: 1 },
    message:
      'The rule reads the column text as text, and the row has no such column',
  },
  {
    holds: 'a fraction for an integer',
    row: { id: 1.5, text: 'a' },
    message:
      'The rule reads the column id as integer, and the row has a number that is not a safe integer',
  },
  {
    holds: 'the text of an integer that is not safe',
    row: { id: '9007199254740993', text: 'a' },
    message:
      'The rule reads the column id as integer, and the row has a number that is not a safe integer',
  },
  {
    holds: 'a text for an integer',
    row: { id: 'a1', text: 'a' },
    message:
      'The rule reads the column id as integer, and the row has a value of the type string',
  },
  {
    holds: 'a number for a text',
    row: { id: 1, text: 1.5 },
    message:
      'The rule reads the column text as text, and the row has a value of the type number',
  },
];

void test.each(refusals, ({ holds, row, message }) =>
  test(`a RowRule refuses a row that holds ${holds}, with the name and the kind of the column`, () => {
    const rule = new RowRule({
      madeBy: 'length 1',
      key: { name: 'id', description: 'The text.', columns: ['id'] },
      reads: { id: 'integer', text: 'text' },
      output: length,
      compute: ({ text }) => ({ value: { length: text.length } }),
    });

    assert.throws(() => rule.read(row), { name: 'TypeError', message });
  }),
);

test('the types refuse a key column that the rule does not read, a key of no column, an async compute, a value of another kind and a row that is gone', () => {
  const key = { name: 'id', description: 'The text.' };
  const reads = { id: 'integer', text: 'text' } as const;
  const rules = [
    new RowRule({
      madeBy: 'length 1',
      // @ts-expect-error -- the rule does not read a column named title
      key: { ...key, columns: ['title'] },
      reads,
      output: length,
      compute: ({ text }) => ({ value: { length: text.length } }),
    }),
    new RowRule({
      madeBy: 'length 1',
      // @ts-expect-error -- a key has at least one column
      key: { ...key, columns: [] },
      reads,
      output: length,
      compute: ({ text }) => ({ value: { length: text.length } }),
    }),
    new RowRule({
      madeBy: 'length 1',
      key: { ...key, columns: ['id'] },
      reads,
      output: length,
      // @ts-expect-error -- compute is synchronous
      compute: async ({ text }) => ({ value: { length: text.length } }),
    }),
    new RowRule({
      madeBy: 'length 1',
      key: { ...key, columns: ['id'] },
      reads,
      output: length,
      // @ts-expect-error -- length is an integer column, and text a string
      compute: ({ text }) => ({ value: { length: text } }),
    }),
    new RowRule({
      madeBy: 'length 1',
      key: { ...key, columns: ['id'] },
      reads,
      output: length,
      // @ts-expect-error -- a loaded row is never gone
      compute: () => ({ gone: true }),
    }),
  ];

  assert.equal(rules.length, 5);
});
