import type { SchemaElement } from 'hyparquet';

import {
  ParquetDecimal,
  ParquetInt96,
  ParquetInterval,
  type ParquetValue,
} from './parquet-value.ts';

// Why a stored value has no exact form. The row that holds it names the file,
// the column and the row (ParquetValueError).
export class UnreadableValue extends Error {
  override name = 'UnreadableValue';
}

// Bytes that a text column holds and that no string can. hyparquet decodes the
// text of a dictionary before it knows the rows that use it, so this stays in
// place of the text until a row reads it.
class InvalidText {
  readonly problem: string;
  readonly cause: Error;

  constructor(problem: string, cause: Error) {
    this.problem = problem;
    this.cause = cause;
  }
}

const textProblems: Readonly<Record<string, string>> = {
  ERR_ENCODING_INVALID_ENCODED_DATA: 'its bytes are not UTF-8',
  ERR_STRING_TOO_LONG: 'its text is longer than a string can be',
};

const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

// The parser that hyparquet calls once for each distinct text of a dictionary.
export function textFromBytes(bytes: Uint8Array): string | InvalidText {
  try {
    return utf8.decode(bytes);
  } catch (error) {
    if (Error.isError(error) && 'code' in error) {
      const problem = textProblems[String(error.code)];
      if (problem !== undefined) return new InvalidText(problem, error);
    }
    throw error;
  }
}

// Turns what hyparquet decoded for a value into the exact value.
export abstract class ValueReader {
  value(stored: unknown): ParquetValue {
    return stored === null ? null : this.read(stored);
  }

  protected abstract read(stored: unknown): ParquetValue;
}

type LeafStorage = Omit<SchemaElement, 'name'>;

// A value in one column chunk of the file.
export abstract class LeafReader extends ValueReader {
  // What the schema that hyparquet reads says of the leaf: its storage with no
  // annotation, so hyparquet gives what the file stores and rounds nothing.
  storage(element: SchemaElement): LeafStorage {
    return {
      type: element.type,
      type_length: element.type_length,
      repetition_type: element.repetition_type,
    };
  }
}

function unexpected(stored: unknown, expected: string): UnreadableValue {
  return new UnreadableValue(
    stored === undefined
      ? 'its column chunk ends before this row'
      : `${typeof stored} where the schema stores ${expected}`,
  );
}

function numberIn(stored: unknown): number {
  if (typeof stored === 'number') return stored;
  throw unexpected(stored, 'a number');
}

function bigintIn(stored: unknown): bigint {
  if (typeof stored === 'bigint') return stored;
  throw unexpected(stored, 'an INT64');
}

function bytesIn(stored: unknown): Uint8Array {
  if (stored instanceof Uint8Array) return stored;
  throw unexpected(stored, 'bytes');
}

function viewIn(stored: unknown): DataView {
  const { buffer, byteOffset, byteLength } = bytesIn(stored);
  return new DataView(buffer, byteOffset, byteLength);
}

export class NullReader extends LeafReader {
  protected override read(stored: unknown): never {
    throw unexpected(stored, 'only nulls');
  }
}

export class BooleanReader extends LeafReader {
  protected override read(stored: unknown): boolean {
    if (typeof stored === 'boolean') return stored;
    throw unexpected(stored, 'a BOOLEAN');
  }
}

// INT32, FLOAT and DOUBLE, which a number holds exactly.
export class NumberReader extends LeafReader {
  protected override read(stored: unknown): number {
    return numberIn(stored);
  }
}

export class Unsigned32Reader extends LeafReader {
  protected override read(stored: unknown): number {
    return numberIn(stored) >>> 0;
  }
}

export class BigintReader extends LeafReader {
  protected override read(stored: unknown): bigint {
    return bigintIn(stored);
  }
}

export class Unsigned64Reader extends LeafReader {
  protected override read(stored: unknown): bigint {
    return BigInt.asUintN(64, bigintIn(stored));
  }
}

export class Float16Reader extends LeafReader {
  protected override read(stored: unknown): number {
    return viewIn(stored).getFloat16(0, true);
  }
}

export class DecimalReader extends LeafReader {
  readonly #scale: number;

  constructor(scale: number) {
    super();
    this.#scale = scale;
  }

  protected override read(stored: unknown): ParquetDecimal {
    return new ParquetDecimal(this.#unscaled(stored), this.#scale);
  }

  #unscaled(stored: unknown): bigint {
    if (typeof stored === 'bigint') return stored;
    if (typeof stored === 'number') return BigInt(stored);
    // Big-endian two's complement, in as many bytes as the writer chose.
    const bytes = bytesIn(stored);
    return bytes.length === 0
      ? 0n
      : BigInt.asIntN(bytes.length * 8, BigInt(`0x${bytes.toHex()}`));
  }
}

export class Int96Reader extends LeafReader {
  // hyparquet joins the two words of an INT96 into one integer, which loses the
  // sign of the nanoseconds (https://github.com/hyparam/hyparquet/issues/232).
  // Read as 12 bytes, each word keeps its own.
  override storage(element: SchemaElement): LeafStorage {
    return {
      ...super.storage(element),
      type: 'FIXED_LEN_BYTE_ARRAY',
      type_length: 12,
    };
  }

  protected override read(stored: unknown): ParquetInt96 {
    const words = viewIn(stored);
    return new ParquetInt96(
      words.getInt32(8, true),
      words.getBigInt64(0, true),
    );
  }
}

export class IntervalReader extends LeafReader {
  protected override read(stored: unknown): ParquetInterval {
    const counts = viewIn(stored);
    return new ParquetInterval(
      counts.getUint32(0, true),
      counts.getUint32(4, true),
      counts.getUint32(8, true),
    );
  }
}

export class TextReader extends LeafReader {
  // The one annotation that hyparquet reads: it decodes each text of a
  // dictionary once, with textFromBytes, and the rows share the string.
  override storage(element: SchemaElement): LeafStorage {
    return { ...super.storage(element), logical_type: { type: 'STRING' } };
  }

  protected override read(stored: unknown): string {
    if (typeof stored === 'string') return stored;
    if (stored instanceof InvalidText)
      throw new UnreadableValue(stored.problem, { cause: stored.cause });
    throw unexpected(stored, 'text');
  }
}

export class UuidReader extends LeafReader {
  protected override read(stored: unknown): string {
    const digits = bytesIn(stored).toHex();
    return [
      digits.slice(0, 8),
      digits.slice(8, 12),
      digits.slice(12, 16),
      digits.slice(16, 20),
      digits.slice(20),
    ].join('-');
  }
}

export class BytesReader extends LeafReader {
  // A copy: hyparquet gives a view, which would keep the whole page of the
  // value in memory for as long as the value is.
  protected override read(stored: unknown): Uint8Array {
    return new Uint8Array(bytesIn(stored));
  }
}

// The groups below are what hyparquet builds from a schema with no annotation,
// where the name of each field is its place in its group.

function groupIn(stored: unknown): object {
  if (typeof stored === 'object' && stored !== null) return stored;
  throw unexpected(stored, 'a group');
}

export class GroupReader extends ValueReader {
  readonly #fields: readonly (readonly [string, ValueReader])[];

  constructor(fields: readonly (readonly [string, ValueReader])[]) {
    super();
    this.#fields = fields;
  }

  protected override read(stored: unknown): ParquetValue {
    const values: unknown[] = Object.values(groupIn(stored));
    return Object.fromEntries(
      this.#fields.map(([name, reader], place) => [
        name,
        reader.value(values[place]),
      ]),
    );
  }
}

// A group that only wraps its one field, as each level of a LIST and a MAP
// does: the value is that of the field.
export class WrapperReader extends ValueReader {
  readonly #field: ValueReader;

  constructor(field: ValueReader) {
    super();
    this.#field = field;
  }

  protected override read(stored: unknown): ParquetValue {
    return this.#field.value(Object.values(groupIn(stored))[0]);
  }
}

export class ListReader extends ValueReader {
  readonly #element: ValueReader;

  constructor(element: ValueReader) {
    super();
    this.#element = element;
  }

  protected override read(stored: unknown): ParquetValue[] {
    if (!Array.isArray(stored)) throw unexpected(stored, 'a repeated field');
    return stored.map((element: unknown) => this.#element.value(element));
  }
}
