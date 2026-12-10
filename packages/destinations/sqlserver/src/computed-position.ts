import type { Format, Json } from '@zukhruf/checkpoint';

// Where the last refresh of a computed dataset that ended current read its
// inputs, as in elt-postgresql: the epoch of the numbering and its
// high-water mark before the reads, the rule's fingerprint, and the identity
// of each relation it read and wrote by name, as a Snowflake stream keeps
// its offset and SQL Server change tracking a version (ADR 0021). The
// identity of a relation is its object_id and its create_date, which a
// relation dropped and made again does not keep.
export type ComputedPosition = {
  readonly epoch: string;
  readonly mark: number;
  readonly fingerprint: string;
  readonly inputs: Readonly<Record<string, string>>;
  readonly outputs: Readonly<Record<string, string>>;
};

export const computedPosition: Format<ComputedPosition> = {
  version: 1,
  encode: (position) => position,
  decode(version, json) {
    if (version !== 1)
      throw new TypeError(`A computed position has no version ${version}`);
    if (
      isRecord(json) &&
      typeof json.epoch === 'string' &&
      typeof json.mark === 'number' &&
      typeof json.fingerprint === 'string' &&
      isIdentities(json.inputs) &&
      isIdentities(json.outputs)
    )
      return {
        epoch: json.epoch,
        mark: json.mark,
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

function isIdentities(json: Json | undefined): json is Record<string, string> {
  return (
    json !== undefined &&
    isRecord(json) &&
    Object.values(json).every((identity) => typeof identity === 'string')
  );
}
