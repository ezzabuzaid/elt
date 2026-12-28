import { isDeepStrictEqual } from 'node:util';

import {
  CheckpointFencedError,
  type CheckpointStore,
  ConsumerGroup,
  CorruptCheckpointError,
  type Engine,
  type Format,
  IncompatibleCheckpointError,
  type Json,
} from '@zukhruf/checkpoint';

import type { MakingTrigger } from './derived-dataset.ts';
import type { DerivedStatus } from './derived-status.ts';
import { jsonObject } from './lossless-json.ts';
import type { Numbering } from './position.ts';

// An input of a computed dataset as the change log of its destination has it
// now: the identity of the relations that log its changes, which a relation
// dropped and made again does not keep, the epoch and min_valid of the
// numbering of its store, and its settled mark.
export type InputLog = Pick<Numbering, 'epoch' | 'minValid'> & {
  readonly identity: string;
  // The settled mark of the input's store, taken before the reads: every
  // commit up to it ended; null while the store has no numbering.
  mark(): Promise<number | null>;
};

// An input of a change log with the mark that a position kept for it.
export type InputMark<Input extends InputLog> = {
  readonly input: Input;
  readonly mark: number;
};

// The change log of the inputs of a computed dataset, as its destination
// keeps it, and the store of the dataset's position in it (ADR 0046). Each
// destination knows only these facts of its own storage; the position and
// the rule that skips a refresh are elt's.
export interface ChangeLog<Input extends InputLog, E extends Engine> {
  // The name of the dataset: the consumer group of its position.
  readonly dataset: string;
  // The SHA-256 of what the dataset declares of its tables: the stream of its
  // position, so a changed declaration starts with none.
  readonly declaration: string;
  // Where the position is kept.
  readonly store: CheckpointStore<E>;
  // The log of each input, in the order of from; null while a relation of
  // one is gone or its store has no numbering yet.
  inputs(): Promise<readonly Input[] | null>;
  // The identity of each table, history and view of the dataset, by name;
  // null while one of them is gone.
  outputs(): Promise<Readonly<Record<string, string>> | null>;
  // Whether an input committed a row or replaced one after its mark. One call
  // asks for every input, so each destination asks in as few round trips as
  // its driver allows.
  changedSince(marked: readonly InputMark<Input>[]): Promise<boolean>;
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
// Server change tracking a version: the rule's fingerprint and reads, each input
// in the order of from, and the identity of each relation of the dataset by name.
// reads is null in a position of version 2, which did not keep it: the next
// refresh reads every input once, and still knows that the rule is the same.
type ComputedPosition = {
  readonly fingerprint: string;
  readonly reads: readonly string[] | null;
  readonly inputs: readonly InputPosition[];
  readonly outputs: Readonly<Record<string, string>>;
};

const computedPosition: Format<ComputedPosition> = {
  version: 3,
  encode: (position) => position,
  decode(version, json) {
    if (version !== 2 && version !== 3)
      throw new TypeError(
        `A computed position of version ${version} is unknown`,
      );
    if (
      jsonObject(json) &&
      typeof json.fingerprint === 'string' &&
      Array.isArray(json.inputs) &&
      json.inputs.every(isInput) &&
      isIdentities(json.outputs) &&
      (version === 2 || isNames(json.reads))
    )
      return {
        fingerprint: json.fingerprint,
        reads: isNames(json.reads) ? json.reads : null,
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

function isNames(json: Json | undefined): json is readonly string[] {
  return Array.isArray(json) && json.every((name) => typeof name === 'string');
}

function isIdentities(json: Json | undefined): json is Record<string, string> {
  return (
    jsonObject(json) &&
    Object.values(json).every((identity) => typeof identity === 'string')
  );
}

// The rule of a refresh as the refresh found it at its start: its
// fingerprint, and whether that is the one of the last refresh that ended
// current; same is false also when that is unknown.
export type IdentifiedRule = {
  readonly fingerprint: string;
  readonly same: boolean;
};

// Ends the refresh current at once, with no counts and no rule, so the stored
// ones stay, when the position of the last refresh that ended current is still
// where the inputs are: the rule's fingerprint and reads, each input's identity
// and epoch and each relation of the dataset are the same, no mark is before its
// min_valid, no input committed or replaced a row after its mark, and it is
// no refresh after the passes with a failed row to try again (ADR 0046).
// Otherwise compare reads every input, told the rule's fingerprint of now and
// whether the position has it (ADR 0053); once it gives that it ended
// current, and the caller did not stop the refresh, the refresh keeps a new
// position, with the marks taken before compare. A position that a later
// refresh claimed stays that refresh's.
export async function fromPosition<Input extends InputLog, E extends Engine>(
  {
    log,
    rule,
    status,
    trigger,
    signal,
  }: {
    readonly log: ChangeLog<Input, E>;
    readonly rule: {
      readonly reads: readonly string[];
      fingerprint(): Promise<string>;
    };
    readonly status: DerivedStatus;
    readonly trigger: MakingTrigger;
    readonly signal: AbortSignal | undefined;
  },
  compare: (rule: IdentifiedRule) => Promise<boolean>,
): Promise<void> {
  // First, so a fingerprint that throws at once leaves no read of the log.
  const identified = rule.fingerprint();
  const logged = [claim(log), log.inputs(), log.outputs()] as const;
  const [fingerprint, claimed, inputs, outputs] = await Promise.all([
    identified,
    ...logged,
  ]).catch(async (error: unknown) => {
    // The claim can hold a transaction open on the connection that the caller
    // writes the failure on, and closes after it.
    await Promise.allSettled(logged);
    throw error;
  });
  const position = claimed.checkpoint?.position;
  const kept =
    position === undefined ||
    inputs === null ||
    position.fingerprint !== fingerprint ||
    !isDeepStrictEqual(position.reads, rule.reads) ||
    !isDeepStrictEqual(position.outputs, outputs)
      ? null
      : still(position.inputs, inputs);
  if (kept !== null && !(await changed(log, kept, trigger))) {
    await status.current();
    return;
  }
  const marked = inputs === null ? null : await marks(inputs);
  const same = position?.fingerprint === fingerprint;
  if (!(await compare({ fingerprint, same })) || signal?.aborted === true)
    return;
  if (marked === null) return;
  const written = await log.outputs();
  if (written === null) return;
  try {
    await claimed.commit({
      fingerprint,
      reads: rule.reads,
      inputs: marked,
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
async function claim<Input extends InputLog, E extends Engine>(
  log: ChangeLog<Input, E>,
) {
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

// Each input with the mark the position kept for it, while each input is
// still where the position kept it: as many inputs, each with the same
// identity and epoch, and its mark not before its min_valid; null otherwise.
function still<Input extends InputLog>(
  kept: readonly InputPosition[],
  inputs: readonly Input[],
): InputMark<Input>[] | null {
  const marked: InputMark<Input>[] = [];
  for (const [index, input] of inputs.entries()) {
    const position = kept[index];
    if (
      position?.identity !== input.identity ||
      position.epoch !== input.epoch ||
      position.mark < input.minValid
    )
      return null;
    marked.push({ input, mark: position.mark });
  }
  return marked.length === kept.length ? marked : null;
}

// Each input with its settled mark, taken before compare reads it; null while
// the store of one has no numbering. One mark at a time: the marks of a
// destination can share one session, as each is a transaction of the one
// connection of an elt-postgresql load.
async function marks(
  inputs: readonly InputLog[],
): Promise<InputPosition[] | null> {
  const marked: InputPosition[] = [];
  for (const input of inputs) {
    const mark = await input.mark();
    if (mark === null) return null;
    marked.push({ identity: input.identity, epoch: input.epoch, mark });
  }
  return marked;
}

// Whether an input committed or replaced a row after its mark, or a refresh
// after the passes finds a failed row to try again. Both questions go out
// without a wait for the other.
async function changed<Input extends InputLog, E extends Engine>(
  log: ChangeLog<Input, E>,
  marked: readonly InputMark<Input>[],
  trigger: MakingTrigger,
): Promise<boolean> {
  const answers = await Promise.all([
    log.changedSince(marked),
    trigger.kind === 'pass' ? log.failed() : false,
  ]);
  return answers.includes(true);
}
