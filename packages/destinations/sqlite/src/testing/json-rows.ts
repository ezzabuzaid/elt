import assert from 'node:assert/strict';

// The rows that a reader in another process printed as JSON. A test reads
// each field as unknown, since the text gives no types.
export function jsonRows(text: string): Record<string, unknown>[] {
  const rows: unknown = JSON.parse(text);
  assert.ok(Array.isArray(rows), 'the text holds an array of rows');
  return rows.map(toFields);
}

// The fields of one object that a store keeps as JSON.
export function jsonObject(text: string): Record<string, unknown> {
  return toFields(JSON.parse(text));
}

function toFields(value: unknown): Record<string, unknown> {
  assert.ok(value instanceof Object, 'the text holds an object');
  assert.ok(!Array.isArray(value), 'the text holds no list');
  return Object.fromEntries<unknown>(Object.entries(value));
}
