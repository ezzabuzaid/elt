import { isDeepStrictEqual } from 'node:util';

import {
  CheckpointFencedError,
  type CheckpointStore,
  ConsumerGroup,
  CorruptCheckpointError,
  type Format,
  IncompatibleCheckpointError,
  type Json,
} from '@zukhruf/checkpoint';

import type { RefreshTrigger } from './derived-dataset.ts';
import type { DerivedStatus } from './derived-status.ts';
import { jsonObject } from './lossless-json.ts';
import type { Numbering } from './position.ts';

// An input of a computed dataset as the change log of its destination has it
// now: the identity of the relations that log its changes, which a relation
// dropped and made again does not keep, and the epoch and min_valid of the
// numbering of its store.
export type InputLog = Pick<Numbering, 'epoch' | 'minValid'> & {
  readonly identity: string;
};

// The change log of the inputs of a computed dataset, as its destination
// keeps it, and the store of the dataset's position in it (ADR 0046). Each
// destination knows only these facts of its own storage; the position and
// the rule that skips a refresh are elt's.
export interface ChangeLog {
  // The name of the dataset: the consumer group of its position.
  readonly dataset: string;
  // The SHA-256 of what the dataset declares of its tables: the stream of its
  // position, so a changed declaration starts with none.
  readonly declaration: string;
  // Where the position is kept.
  readonly store: CheckpointStore<unknown>;
  // The log of each input, in the order of from; null while a relation of
  // one is gone or its store has no numbering yet.
  inputs(): Promise<readonly InputLog[] | null>;
  // The identity of each table, history and view of the dataset, by name;
  // null while one of them is gone.
  outputs(): Promise<Readonly<Record<string, string>> | null>;
  // The settled mark of each input, in the order of from, taken before the
  // reads: every commit up to it ended; null while a store has no numbering.
  marks(): Promise<readonly number[] | null>;
  // Whether an input committed a row or replaced one after its mark, each
  // mark in the order of from.
  changedSince(marks: readonly number[]): Promise<boolean>;
  // Whether an output row of the dataset failed.
  failed(): Promise<boolean>;
}

// An input as the refresh that kept the position read it: its identity, the
// epoch of its numbering and the mark taken before the read.
type InputPosition = {
  readonly identity: string;
  readonly epoch: string;
  readonly mark: number;
};

// Where the last refresh of a computed dataset that ended current read its
// inputs, as a Snowflake stream keeps the offset of its consumer and SQL
// Server change tracking a version: the rule's fingerprint, each input in the
// order of from, and the identity of each relation of the dataset by name.
type ComputedPosition = {
  readonly fingerprint: string;
  readonly inputs: readonly InputPosition[];
  readonly outputs: Readonly<Record<string, string>>;
};

const computedPosition: Format<ComputedPosition> = {
  version: 2,
  encode: (position) => position,
  decode(version, json) {
    if (version !== 2)
      throw new TypeError(
        `A computed position of version ${version} is unknown`,
      );
    if (
      jsonObject(json) &&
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

function isInput(json: Json): json is InputPosition {
  return (
    jsonObject(json) &&
    typeof json.identity === 'string' &&
    typeof json.epoch === 'string' &&
    typeof json.mark === 'number'
  );
}

function isIdentities(json: Json | undefined): json is Record<string, string> {
  return (
    jsonObject(json) &&
    Object.values(json).every((identity) => typeof identity === 'string')
  );
}

// Ends the refresh current at once, with no counts, so the stored counts
// stay, when the position of the last refresh that ended current is still
// where the inputs are: the rule's fingerprint, each input's identity and
// epoch and each relation of the dataset are the same, no mark is before its
// min_valid, no input committed or replaced a row after its mark, and it is
// no refresh after the passes with a failed row to try again (ADR 0046).
// Otherwise compare reads every input; once it gives that it ended current,
// and the caller did not stop the refresh, the refresh keeps a new position,
// with the marks taken before compare. A position that a later refresh
// claimed stays that refresh's.
export async function fromPosition(
  {
    log,
    rule,
    status,
    trigger,
    signal,
  }: {
    readonly log: ChangeLog;
    readonly rule: { fingerprint(): Promise<string> };
    readonly status: DerivedStatus;
    readonly trigger: RefreshTrigger;
    readonly signal: AbortSignal | undefined;
  },
  compare: () => Promise<boolean>,
): Promise<void> {
  const [claimed, fingerprint, inputs, outputs] = await Promise.all([
    claim(log),
    rule.fingerprint(),
    log.inputs(),
    log.outputs(),
  ]);
  const position = claimed.checkpoint?.position;
  if (
    position !== undefined &&
    inputs !== null &&
    position.fingerprint === fingerprint &&
    isDeepStrictEqual(position.outputs, outputs) &&
    position.inputs.length === inputs.length &&
    position.inputs.every((kept, index) => {
      const now = inputs[index];
      return (
        now !== undefined &&
        kept.identity === now.identity &&
        kept.epoch === now.epoch &&
        kept.mark >= now.minValid
      );
    }) &&
    !(await changed(log, position, trigger))
  ) {
    await status.current();
    return;
  }
  const marks = await log.marks();
  if (!(await compare()) || signal?.aborted === true) return;
  if (inputs === null || marks === null) return;
  const written = await log.outputs();
  if (written === null) return;
  try {
    await claimed.commit({
      fingerprint,
      inputs: inputs.map(({ identity, epoch }, index) => {
        const mark = marks[index];
        if (mark === undefined)
          throw new TypeError(
            `Computed dataset ${log.dataset} has ${inputs.length} inputs and ${marks.length} marks`,
          );
        return { identity, epoch, mark };
      }),
      outputs: written,
    });
  } catch (error) {
    // A later refresh claimed the position, and keeps its own.
    if (!(error instanceof CheckpointFencedError)) throw error;
  }
}

// The position of the dataset. One this format cannot read, such as one of
// an older format, or one whose row is broken, is reset, and the refresh reads
// its inputs in full and keeps a new one: a reset is the reader's next step
// for both (checkpoint ADR 0012), and a full read rebuilds what a position
// only saves.
async function claim(log: ChangeLog) {
  const group = new ConsumerGroup(log.dataset, log.store);
  const key = { stream: log.declaration, partition: '0' };
  try {
    return await group.claim(key, computedPosition);
  } catch (error) {
    if (
      !(error instanceof IncompatibleCheckpointError) &&
      !(error instanceof CorruptCheckpointError)
    )
      throw error;
    await group.reset({ stream: log.declaration });
    return group.claim(key, computedPosition);
  }
}

// Whether an input committed or replaced a row after its mark, or a refresh
// after the passes finds a failed row to try again. Both questions go out
// without a wait for the other.
async function changed(
  log: ChangeLog,
  position: ComputedPosition,
  trigger: RefreshTrigger,
): Promise<boolean> {
  const answers = await Promise.all([
    log.changedSince(position.inputs.map(({ mark }) => mark)),
    trigger.kind === 'pass' ? log.failed() : false,
  ]);
  return answers.includes(true);
}
