import assert from 'node:assert/strict';

import { test } from '@zukhruf/parameterized-test';

import { type DatasetFeature, parseDatasetFeatures } from './index.ts';

const footer = (features: Readonly<Record<string, unknown>>) => [
  { key: 'ARROW:schema', value: '/////w==' },
  { key: 'huggingface', value: JSON.stringify({ info: { features } }) },
];

const tag = { names: ['O', 'B-PER'], _type: 'ClassLabel' };
const words = { dtype: 'string', _type: 'Value' };

const tagged: DatasetFeature = { kind: 'class-label', names: ['O', 'B-PER'] };
const text: DatasetFeature = { kind: 'other', type: 'Value' };
const list = (item: DatasetFeature): DatasetFeature => ({
  kind: 'list',
  item,
});
const struct = (
  fields: Readonly<Record<string, DatasetFeature>>,
): DatasetFeature => ({
  kind: 'struct',
  fields: new Map(Object.entries(fields)),
});

// Breaks when a spelling of `datasets` is not known, or loses what is in it. The
// JSON is that of `datasets` 5.2.0, but for the last four, which it still reads.
void test.each<[string, unknown, DatasetFeature]>(
  [
    ['a ClassLabel', tag, tagged],
    ['an Image', { _type: 'Image' }, { kind: 'image' }],
    [
      'an Audio with a rate',
      { sampling_rate: 16000, _type: 'Audio' },
      { kind: 'audio', samplingRate: 16000 },
    ],
    [
      'an Audio with the rate of its bytes',
      { _type: 'Audio' },
      { kind: 'audio', samplingRate: undefined },
    ],
    ['a Value', words, text],
    [
      'a Translation',
      { languages: ['en', 'fr'], _type: 'Translation' },
      { kind: 'other', type: 'Translation' },
    ],
    ['a List', { feature: tag, _type: 'List' }, list(tagged)],
    [
      'a List with a length',
      { feature: tag, length: 2, _type: 'List' },
      list(tagged),
    ],
    [
      'a List of a LargeList',
      { feature: { feature: tag, _type: 'LargeList' }, _type: 'List' },
      list(list(tagged)),
    ],
    [
      'a struct',
      { verdict: tag, text: words },
      struct({ verdict: tagged, text }),
    ],
    [
      'a struct with a field that is named _type',
      { _type: tag, text: words },
      struct({ _type: tagged, text }),
    ],
    [
      'a List of a struct',
      { feature: { role: tag, text: words }, _type: 'List' },
      list(struct({ role: tagged, text })),
    ],
    [
      'an old ClassLabel',
      {
        num_classes: 2,
        names: ['O', 'B-PER'],
        names_file: null,
        id: null,
        _type: 'ClassLabel',
      },
      tagged,
    ],
    [
      'an old Sequence',
      { feature: tag, length: -1, id: null, _type: 'Sequence' },
      list(tagged),
    ],
    [
      'an old Sequence of a struct, which the file has as a struct of lists',
      { feature: { role: tag, text: words }, _type: 'Sequence' },
      struct({ role: list(tagged), text: list(text) }),
    ],
    ['an old list', [tag], list(tagged)],
  ],
  ([name, written, expected]) =>
    test(`${name} is read with all that is in it`, () => {
      const features = parseDatasetFeatures(footer({ column: written }));

      assert.strictEqual(features.kind, 'described');
      assert.deepEqual(features.columns, new Map([['column', expected]]));
    }),
);

// Breaks when a feature of a newer `datasets`, or one whose names are no text,
// takes away what the footer says of the other columns.
test('a feature that is not known leaves the others as they are', () => {
  const features = parseDatasetFeatures(
    footer({
      mesh: { _type: 'Mesh' },
      numbered: { names: [1, 2], _type: 'ClassLabel' },
      label: tag,
    }),
  );

  assert.strictEqual(features.kind, 'described');
  assert.deepEqual(
    features.columns,
    new Map<string, DatasetFeature>([
      ['mesh', { kind: 'other', type: 'Mesh' }],
      ['numbered', { kind: 'other', type: 'ClassLabel' }],
      ['label', tagged],
    ]),
  );
});

// Breaks when a file of another program looks like a broken one of `datasets`.
void test.each<[string, { key: string; value: string | null }[]]>(
  [
    ['no such key', [{ key: 'pandas', value: '{}' }]],
    ['the key with no value', [{ key: 'huggingface', value: null }]],
  ],
  ([name, metadata]) =>
    test(`a footer with ${name} has no features`, () => {
      assert.deepEqual(parseDatasetFeatures(metadata), { kind: 'absent' });
    }),
);

// Breaks when a broken text throws, which would stop a reader of the rows, or when
// it reads as a dataset that describes no column.
void test.each<[string, string, RegExp]>(
  [
    ['is no JSON', '{"info": ', /JSON/],
    ['has no features', '{"info": {}}', /info\.features/],
    ['has a number for a feature', '{"info":{"features":{"id":5}}}', /\.id/],
  ],
  ([name, value, reason]) =>
    test(`a text that ${name} is unreadable, with the reason`, () => {
      const features = parseDatasetFeatures([{ key: 'huggingface', value }]);

      assert.strictEqual(features.kind, 'unreadable');
      assert.match(features.reason, reason);
    }),
);
