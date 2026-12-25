import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Identifiers, keptColumns } from './index.ts';

class ExactIdentifiers extends Identifiers {
  protected readonly maxBytes = Infinity;
  protected readonly ownColumns = ['loaded_at', 'committed_in'];

  key(name: string): string {
    return name;
  }
}

// A store that takes note and Note for one name, as SQLite and SQL Server do.
class FoldingIdentifiers extends ExactIdentifiers {
  override key(name: string): string {
    return name.toLowerCase();
  }
}

const exactNames = new ExactIdentifiers();
const foldedNames = new FoldingIdentifiers();
const named = (...names: string[]) => names.map((name) => ({ name }));

test('names that differ only in case are one column when the destination takes them for one, and two when it does not', () => {
  const declared = named('ID', 'Note');
  const stored = named('iD', 'NOTE', 'Gone');
  const shown = ['Id'];

  const folded = keptColumns(declared, stored, shown, foldedNames);
  const apart = keptColumns(declared, stored, shown, exactNames);

  assert.deepEqual(folded, { kept: ['Gone'], returning: new Set(['Note']) });
  assert.deepEqual(apart, {
    kept: ['iD', 'NOTE', 'Gone'],
    returning: new Set(),
  });
});

test("the destination's own columns are never kept, in any spelling it takes for them, nor is a column that starts with _elt_", () => {
  const stored = named(
    'id',
    'Loaded_At',
    'committed_in',
    '_elt_row_hash',
    '_ELT_Loaded',
    'loaded_at_1',
    'elt_row_hash',
    'a_elt_b',
  );

  const { kept } = keptColumns(named('id'), stored, ['id'], foldedNames);

  assert.deepEqual(kept, ['loaded_at_1', 'elt_row_hash', 'a_elt_b']);
});

test('no column is returning when no reader view is stored, and the kept columns are still given', () => {
  const columns = keptColumns(
    named('id', 'note'),
    named('id', 'note', 'gone'),
    null,
    exactNames,
  );

  assert.deepEqual(columns, { kept: ['gone'], returning: new Set() });
});

test('the kept columns are in the order the table stores them', () => {
  const { kept } = keptColumns(
    named('id'),
    named('zeta', 'id', 'alpha', 'loaded_at', 'mid'),
    ['id', 'loaded_at'],
    exactNames,
  );

  assert.deepEqual(kept, ['zeta', 'alpha', 'mid']);
});

test('a declared column that the table does not store is neither kept nor returning', () => {
  const columns = keptColumns(
    named('id', 'added'),
    named('id'),
    ['id'],
    exactNames,
  );

  assert.deepEqual(columns, { kept: [], returning: new Set() });
});

test('a declared column that the table stores and the reader view does not show is returning, and not kept', () => {
  const columns = keptColumns(
    named('id', 'note'),
    named('id', 'note', 'gone'),
    ['id', 'loaded_at'],
    exactNames,
  );

  assert.deepEqual(columns, { kept: ['gone'], returning: new Set(['note']) });
});

test('every stored declared column is returning when the reader view shows no column', () => {
  const { returning } = keptColumns(
    named('id', 'note', 'added'),
    named('id', 'note', 'loaded_at'),
    [],
    exactNames,
  );

  assert.deepEqual(returning, new Set(['id', 'note']));
});

test('a name with a quote, a space and a letter outside ASCII is given as it is stored and as it is declared', () => {
  const gone = `the "Größe" of 'it'`;
  const back = `the "Länge" of 'it'`;

  const columns = keptColumns(
    named('id', back),
    named('id', gone, back),
    ['id'],
    exactNames,
  );

  assert.deepEqual(columns, { kept: [gone], returning: new Set([back]) });
});
