import type { Engine, Write } from '@zukhruf/checkpoint';

import type { PipelineClock } from './clock.ts';
import type { Partition } from './partition.ts';
import type { FailureType, KeyValue } from './source.ts';
import type { Stream } from './stream.ts';

// Accepted input: records (including deduplication no-ops) and deletions
// (including keys that were already absent).
export type WriteCount = {
  readonly count: number;
  readonly deleted: number;
};

// A target has one writer, as in Airbyte: an overwrite replaces the whole
// target and a snapshot deletes keys it once saw, so a second writer's rows
// would be lost. Clearing the target releases it.
export class TargetOwnedError extends TypeError {
  override name = 'TargetOwnedError';
  constructor(target: string, owner: string, writer: string) {
    super(
      `Target ${target} is written by ${owner}; ${writer} cannot write it. A target has one writer; clear the owning copy, or drop the target, to reassign it.`,
    );
  }
}

// What did not load: one partition, or the whole copy when partition is null.
export type LoadFailure = {
  readonly partition: Partition | null;
  readonly error: unknown;
  readonly failureType: FailureType;
};

type KeyedDeletion = {
  readonly type: 'DELETE';
  readonly key: Readonly<Record<string, KeyValue>>;
};

// What a stage applies, in source order. A DELETE carries a cursor exactly
// when the copy deduplicates with cursor_newer: the deletion then competes
// with the records of its key by that cursor. A RESET of the whole stream
// opens a reload (see Stage.reloading). A RESET of one partition drops what
// the stage holds of it, and the next commit first empties that partition of
// the target.
export type WriteOperation =
  | { readonly type: 'RECORD'; readonly data: unknown }
  | (KeyedDeletion & { readonly cursor?: never })
  | (KeyedDeletion & { readonly cursor: string | number })
  | { readonly type: 'RESET'; readonly partition: Partition | null };

export type DeleteOperation = Extract<
  WriteOperation,
  { readonly type: 'DELETE' }
>;

// Scalar values in a target field, without exposing storage mechanisms.
export type FieldValues = (field: string) => AsyncIterable<unknown>;

// One stream's open load of its target. What is applied between two commits
// becomes durable and visible together, or not at all.
export type Stage<E extends Engine> = AsyncDisposable & {
  // The target holds none of the copy's earlier rows: this load creates it,
  // or starts a reload over, so the copy reads from no checkpoint. A target
  // evolved to a changed shape keeps its rows and is not fresh.
  readonly fresh: boolean;
  // A reload is open: commits go to a hidden target that readers cannot see
  // until complete() swaps it in, so a reload that fails resumes from its
  // checkpoints. A RESET of the whole stream opens one, as does prepare for an
  // overwrite whose stored target no longer fits; prepare also continues the
  // one a copy's last run left open.
  readonly reloading: boolean;
  // The stream ended without a failure: an open reload replaces the target,
  // in a transaction of its own or in the write it gives checkpoint, as
  // commit does, so the swap and the checkpoint that ends the reload commit
  // together (ADR 0038).
  complete(
    checkpoint?: (write: Write<E> | undefined) => Promise<void>,
  ): Promise<void>;
  // The values that the target keeps, excluding pending stage operations:
  // its rows, and the replaced rows that a destination keeps for readings as
  // of a position. Read while holding the target's write lock, including
  // after commit reacquires it.
  values: FieldValues;
  apply(operation: WriteOperation): Promise<void>;
  // Makes everything applied so far durable and visible, in a transaction of
  // its own, or with the checkpoint that checkpoint commits. A stage whose
  // load keeps the checkpoints on its own connection merges inside the write
  // it gives checkpoint, so the rows and the checkpoint commit together,
  // exactly once; any other stage commits first and gives undefined, at
  // least once (ADR 0038).
  commit(
    checkpoint?: (write: Write<E> | undefined) => Promise<void>,
  ): Promise<void>;
  // Drops everything applied since the last commit.
  discard(): Promise<void>;
};

// A destination's loading strategy for one stream; its Load prepares the
// stream's Stage.
export abstract class Writer<E extends Engine> {
  readonly stream: Stream;

  constructor(stream: Stream) {
    this.stream = stream;
  }

  // Empties the target and releases its owner, refusing another writer's target.
  // Acknowledges the committed result while holding the target's write lock.
  abstract clear(
    clearing: Clearing<E>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void>;
}

// Who clears a target: writer names the copy, as in a load. A destination
// that records each change of its rows dates the clear on clock, and names
// it by connection, as it records a load (Destination.load).
export type Clearing<E extends Engine> = {
  readonly writer: string;
  readonly clock: PipelineClock;
  readonly connection: string;
  // Resets the checkpoint of the copy, which fences a live run of it, in the
  // transaction that write gets, as the checkpoint of a Stage commits. The
  // clear empties the target and refuses another writer's in write, so the
  // rows and the checkpoint go together or both stay (ADR 0054).
  readonly reset: (write: Write<E>) => Promise<void>;
};
