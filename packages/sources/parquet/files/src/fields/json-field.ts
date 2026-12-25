import type { ParquetType } from '@eltjs/codec-parquet';
import { type JsonValue, OpenShape, lossless } from '@eltjs/elt';

import {
  Field,
  UnstorableValue,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';

// elt has a field for a JSON object, and none for any other JSON value.
export class JsonField extends Field {
  readonly meaning = 'a JSON object';

  schema(nullable: boolean) {
    return { type: orNull('object', nullable) };
  }

  protected typedReader({ kind }: ParquetType): ValueReader | undefined {
    if (kind !== 'json') return undefined;
    return (value) =>
      typeof value === 'string' ? jsonObject(value) : misread(value);
  }
}

const openShape = new OpenShape();

// Throws for a text that JSON.parse gives no exact value for.
function jsonObject(text: string): JsonValue {
  const parsed = parsedJson(text);
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed))
    throw new UnstorableValue(
      'it is JSON and not an object, which is the only JSON value that elt has a field for',
    );
  refuseUnwritable(parsed);
  if (!lossless(parsed))
    throw new UnstorableValue('elt has no -0 in a list or an object');
  if (membersIn(text) !== namesIn(text))
    throw new UnstorableValue(
      'it is a JSON object with two values for one name, of which elt keeps one',
    );
  return parsed;
}

function parsedJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    throw new UnstorableValue(`it is not JSON: ${error.message}`, {
      cause: error,
    });
  }
}

// A destination takes the text that elt writes, which has no lone surrogate and
// a limit of levels. This check comes before every other walk of the value, since
// a value of more levels can overflow the stack.
function refuseUnwritable(value: object): void {
  try {
    openShape.json(value, 'of JSON');
  } catch (error) {
    if (!(error instanceof TypeError)) throw error;
    throw new UnstorableValue(error.message, { cause: error });
  }
}

// How many members the parsed objects have. Throws for a number that JSON.parse
// rounds.
function membersIn(text: string): number {
  let members = 0;
  JSON.parse(
    text,
    function (
      this: unknown,
      _name: string,
      value: unknown,
      { source }: { readonly source?: string },
    ) {
      if (!Array.isArray(this)) members += 1;
      if (typeof value === 'number' && source !== undefined)
        refuseRounded(source, value);
      return value;
    },
  );
  // The reviver is also called for the value as a whole.
  return members - 1;
}

// How many names the objects of the text have: each has the one colon after it
// that is in no string.
function namesIn(text: string): number {
  let names = 0;
  let inString = false;
  for (let at = 0; at < text.length; at += 1) {
    const character = text[at];
    if (character === '"') inString = !inString;
    else if (character === '\\') at += 1;
    else if (character === ':' && !inString) names += 1;
  }
  return names;
}

function refuseRounded(source: string, value: number): void {
  if (
    !Number.isFinite(value) ||
    canonicalNumber(source) !== canonicalNumber(String(value))
  )
    throw new UnstorableValue(
      `it has the number ${source}, which a number of 64 bits rounds to ${value}`,
    );
}

// One text for each number: 1.50, 15e-1 and 1.5 have the same.
function canonicalNumber(literal: string): string {
  const [mantissa = '', exponent = '0'] = literal.toLowerCase().split('e');
  const [integer = '', fraction = ''] = mantissa.replace('-', '').split('.');
  const digits = `${integer}${fraction}`.replace(/^0+/, '');
  const significant = digits.replace(/0+$/, '');
  if (significant === '') return '0';
  const scale =
    Number(exponent) - fraction.length + digits.length - significant.length;
  return `${mantissa.startsWith('-') ? '-' : ''}${significant}e${scale}`;
}
