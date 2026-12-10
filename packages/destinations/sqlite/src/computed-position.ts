import type { Format, Json } from '@zukhruf/checkpoint';

// Where the last refresh of a computed dataset that ended current read its
// inputs: the rule's fingerprint, each table of from as it read it, and the
// identity of each table and view of the dataset by name, as a Snowflake
// stream keeps its offset and SQL Server change tracking a version (ADR
// 0013). The identity of a table or a view is the rowid of its row in
// sqlite_schema: one dropped and made again has another, unless it was the
// newest object of its file.
export type ComputedPosition = {
  readonly fingerprint: string;
  readonly inputs: readonly InputPosition[];
  readonly outputs: Readonly<Record<string, number>>;
};

// A table of from as the refresh read it, in the order of from. Each file
// numbers its own commits, so each input keeps the epoch of its file and the
// newest commit that the read's snapshot saw, and the identity of its raw
// table and its history by name.
export type InputPosition = {
  readonly file: string;
  readonly epoch: string;
  readonly mark: number;
  readonly tables: Readonly<Record<string, number>>;
};

export const computedPosition: Format<ComputedPosition> = {
  version: 1,
  encode: (position) => position,
  decode(version, json) {
    if (version !== 1)
      throw new TypeError(`A computed position has no version ${version}`);
    if (
      isRecord(json) &&
      typeof json.fingerprint === 'string' &&
      Array.isArray(json.inputs) &&
      json.inputs.every(isInput) &&
      isIdentities(json.outputs)
    )
      return {
        fingerprint: json.fingerprint,
        inputs: json.inputs,
        outputs: json.outputs,
      };
    throw new TypeError(
      `A computed position is not one: ${JSON.stringify(json)}`,
    );
  },
};

function isRecord(json: Json): json is { readonly [key: string]: Json } {
  return typeof json === 'object' && json !== null && !Array.isArray(json);
}

function isInput(json: Json): json is InputPosition {
  return (
    isRecord(json) &&
    typeof json.file === 'string' &&
    typeof json.epoch === 'string' &&
    typeof json.mark === 'number' &&
    isIdentities(json.tables)
  );
}

function isIdentities(json: Json | undefined): json is Record<string, number> {
  return (
    json !== undefined &&
    isRecord(json) &&
    Object.values(json).every((rowid) => typeof rowid === 'number')
  );
}
