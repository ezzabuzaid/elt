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
  type Write,
} from '@zukhruf/checkpoint';

import type { MakingTrigger } from './derived-dataset.ts';
import type { DerivedStatus } from './derived-status.ts';
import { jsonObject } from './lossless-json.ts';
import type { Numbering } from './position.ts';

// Relations as the change log of their store has them now: their identity,
// which a relation dropped and made again does not keep, and the epoch and
// min_valid of the numbering of their store.
type Logged = Pick<Numbering, 'epoch' | 'minValid'> & {
  readonly identity: string | null;
};

// An input of a computed dataset, by the relations that log its changes.
export type InputLog = Logged & {
  readonly identity: string;
  // The settled mark of the input's store, taken before the reads: every
  // commit up to it ended; null while the store has no numbering.
  mark(): Promise<number | null>;
};

// Every table, history and view of a dataset; the identity is null while one
// of them is gone.
export type OutputLog = Logged & {
  // The newest number that the store of the dataset gave out, also to a commit
  // that did not end: a load that opens later commits only after it.
  readonly mark: number;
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
  outputs(): Promise<OutputLog>;
  // Whether an input committed a row or replaced one after its mark, or a
  // refresh of the dataset, of any program, committed after outputsMark. One
  // call asks for all, so each destination asks in as few round trips as its
  // driver allows.
  changedSince(
    inputs: readonly InputMark<Input>[],
    outputsMark: number,
  ): Promise<boolean>;
  // What the commit of the position runs in its transaction: it throws closed
  // when a later refresh of the dataset closed the load of this one, and else
  // lets none open until the transaction ends.
  whileOpen(closed: Error): Write<E>;
  // Whether an output row of the dataset failed.
  failed(): Promise<boolean>;
}

// Relations as the refresh that kept the position found them.
type LoggedPosition = {
  readonly identity: string;
  readonly epoch: string;
  readonly mark: number;
};

// Where the last refresh of a computed dataset that ended current read its
// inputs, as a Snowflake stream keeps the offset of its consumer and SQL
// Server change tracking a version, and where it left its outputs: the mark
// of an input is taken before its read, and the mark of the outputs after the
// last write.
type ComputedPosition = {
  readonly fingerprint: string;
  readonly reads: readonly string[];
  // In the order of from.
  readonly inputs: readonly LoggedPosition[];
  readonly outputs: LoggedPosition;
};

// A position of version 2 or 3, which kept no mark of the outputs: the next
// refresh reads every input once, and still knows that the rule is the same.
type UnmarkedPosition = Pick<ComputedPosition, 'fingerprint'>;

const computedPosition: Format<ComputedPosition | UnmarkedPosition> = {
  version: 4,
  encode: (position) => position,
  decode(version, json) {
    if (version !== 2 && version !== 3 && version !== 4)
      throw new TypeError(
        `A computed position of version ${version} is unknown`,
      );
    if (jsonObject(json) && typeof json.fingerprint === 'string') {
      const { fingerprint, reads, inputs, outputs } = json;
      if (version !== 4) return { fingerprint };
      if (
        isNames(reads) &&
        Array.isArray(inputs) &&
        inputs.every(isLogged) &&
        isLogged(outputs)
      )
        return { fingerprint, reads, inputs, outputs };
    }
    throw new TypeError(
      `A computed position is not one: ${JSON.stringify(json)}`,
    );
  },
};

function isLogged(json: Json | undefined): json is LoggedPosition {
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

// Whether this rule made a stored output: proven by the mark of a position,
// assumed at the word of a position that kept no mark or whose store has
// another epoch now, or unknown.
export type Provenance = 'proven' | 'assumed' | 'unknown';

// The rule of a refresh as the refresh found it at its start.
export type IdentifiedRule = {
  readonly fingerprint: string;
  provenance(output: { readonly committedIn: number }): Provenance;
};

// Ends the refresh current at once, with no counts and no rule, so the stored
// ones stay, when the position of the last refresh that ended current is still
// where the inputs and the outputs are: the rule's fingerprint and reads and
// the identity and epoch of each are the same, no mark is before its min_valid,
// no input committed or replaced a row after its mark, no refresh of any
// program committed to the dataset after the mark of the outputs, and it is no
// refresh after the passes with a failed row to try again (ADR 0046).
// Otherwise compare reads every input, told the rule's fingerprint of now and
// which outputs this rule is known to have made (ADR 0053); once it gives that
// each output is what this rule makes, and the caller did not stop the refresh,
// the refresh keeps a new position. A position that a later refresh claimed
// stays that refresh's.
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
  if (
    position !== undefined &&
    'outputs' in position &&
    position.fingerprint === fingerprint &&
    isDeepStrictEqual(position.reads, rule.reads) &&
    inputs !== null &&
    stands(position.outputs, outputs)
  ) {
    const kept = still(position.inputs, inputs);
    if (
      kept !== null &&
      !(await changed(log, kept, position.outputs.mark, trigger))
    ) {
      await status.current();
      return;
    }
  }
  const marked = inputs === null ? null : await marks(inputs);
  const provenance = provenanceBy(fingerprint, position, outputs);
  if (!(await compare({ fingerprint, provenance })) || signal?.aborted === true)
    return;
  if (marked === null) return;
  const { identity, epoch, mark } = await log.outputs();
  if (identity === null) return;
  const closed = new Error(
    `A later refresh of dataset ${log.dataset} closed this one, so it keeps no position`,
  );
  try {
    // The mark holds each commit of this refresh, and none of another program
    // while the load of this one is open: a later refresh closes it first.
    await claimed.commit(
      {
        fingerprint,
        reads: rule.reads,
        inputs: marked,
        outputs: { identity, epoch, mark },
      },
      { write: log.whileOpen(closed) },
    );
  } catch (error) {
    // A later refresh claimed the position, and keeps its own, or wrote rows
    // that this one does not know.
    if (error !== closed && !(error instanceof CheckpointFencedError))
      throw error;
  }
}

// Tells which stored outputs the rule of fingerprint made: those that no commit
// wrote after the refresh of the same rule that kept position. min_valid says
// nothing here, as a stored row keeps its commit.
function provenanceBy(
  fingerprint: string,
  position: ComputedPosition | UnmarkedPosition | undefined,
  { epoch }: OutputLog,
): IdentifiedRule['provenance'] {
  if (position?.fingerprint !== fingerprint) return () => 'unknown';
  if (!('outputs' in position)) return () => 'assumed';
  const { outputs } = position;
  // A store that was restored has another epoch and the rows of its backup.
  return ({ committedIn }) => {
    if (committedIn > outputs.mark) return 'unknown';
    return outputs.epoch === epoch ? 'proven' : 'assumed';
  };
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

// Whether relations are still where a position kept them, but for the commits
// after its mark.
function stands(position: LoggedPosition, logged: Logged): boolean {
  return (
    position.identity === logged.identity &&
    position.epoch === logged.epoch &&
    position.mark >= logged.minValid
  );
}

// Each input with the mark the position kept for it, while there are as many
// inputs and each stands; null otherwise.
function still<Input extends InputLog>(
  kept: readonly LoggedPosition[],
  inputs: readonly Input[],
): InputMark<Input>[] | null {
  const marked: InputMark<Input>[] = [];
  for (const [index, input] of inputs.entries()) {
    const position = kept[index];
    if (position === undefined || !stands(position, input)) return null;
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
): Promise<LoggedPosition[] | null> {
  const marked: LoggedPosition[] = [];
  for (const input of inputs) {
    const mark = await input.mark();
    if (mark === null) return null;
    marked.push({ identity: input.identity, epoch: input.epoch, mark });
  }
  return marked;
}

// Whether an input or the outputs changed after their mark, or a refresh after
// the passes finds a failed row to try again. Both questions go out without a
// wait for the other.
async function changed<Input extends InputLog, E extends Engine>(
  log: ChangeLog<Input, E>,
  inputs: readonly InputMark<Input>[],
  outputsMark: number,
  trigger: MakingTrigger,
): Promise<boolean> {
  const answers = await Promise.all([
    log.changedSince(inputs, outputsMark),
    trigger.kind === 'pass' ? log.failed() : false,
  ]);
  return answers.includes(true);
}
