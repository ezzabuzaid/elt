import type {
  Engine,
  Format,
  MapState,
  PartitionContext,
  StreamPartition,
  Write,
} from '@zukhruf/checkpoint';
import type {
  GroupedSnapshotIndex,
  SnapshotIndex,
} from '@zukhruf/snapshot-differential';
import { SqliteGroupedSnapshotIndex } from '@zukhruf/snapshot-differential/sqlite';

import type { CopyPosition } from './copy-position.ts';
import type { PartitionStates } from './source.ts';

// The snapshot indexes of one partition: the one of diffSnapshot and the
// one of diffGroupedSnapshot, each there once a diff of a claim asked for it.
type Indexes = {
  readonly flat: SnapshotIndex | undefined;
  readonly grouped: LentGroupedSnapshotIndex | undefined;
};

// The indexes that equal the snapshots that checkpoint checkpointId of their
// partition saved, as the claim of epoch committed it.
type Kept = {
  readonly indexes: Indexes;
  readonly epoch: bigint;
  readonly checkpointId: number;
};

// The snapshot indexes of each partition of one connection's copies that the
// last pass left equal to the checkpoint that it committed, kept from one
// pass of a run or a watch to the next, as Flink's local recovery keeps a
// task's state on its machine and reads the remote copy only when the local
// one is not known to match (ADR 0049). A pass that finds its partition's
// index here diffs against it and reads no snapshot from the store.
export class SnapshotIndexes implements AsyncDisposable {
  readonly #kept = new Map<string, Kept>();

  // The map states of the partition that context claimed, with the indexes
  // kept of its snapshots when they still equal the stored ones: no claim or
  // reset came between the claim that committed them and this one, as each
  // takes the next epoch (checkpoint ADR 0019), and this claim read the
  // checkpoint that they equal. Any other kept indexes are disposed.
  async claimed<E extends Engine>(
    context: PartitionContext<CopyPosition, E>,
  ): Promise<ClaimedStates<E>> {
    const key = this.#key(context);
    const kept = this.#kept.get(key);
    if (kept === undefined) return new ClaimedStates(context, this, unfilled);
    this.#kept.delete(key);
    if (
      context.epoch.value === kept.epoch + 1n &&
      context.checkpoint?.checkpointId === kept.checkpointId
    )
      return new ClaimedStates(context, this, {
        kind: 'mirrored',
        indexes: kept.indexes,
        checkpointId: kept.checkpointId,
      });
    await disposeOf(kept.indexes);
    return new ClaimedStates(context, this, unfilled);
  }

  // Keeps indexes, which equal the snapshots that checkpoint checkpointId of
  // context's partition saved, for the next pass.
  async keep<E extends Engine>(
    context: PartitionContext<CopyPosition, E>,
    indexes: Indexes,
    checkpointId: number,
  ): Promise<void> {
    const key = this.#key(context);
    const replaced = this.#kept.get(key);
    this.#kept.set(key, { indexes, epoch: context.epoch.value, checkpointId });
    if (replaced !== undefined) await disposeOf(replaced.indexes);
  }

  #key({ stream, partition }: StreamPartition): string {
    return JSON.stringify([stream, partition]);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    const kept = [...this.#kept.values()];
    this.#kept.clear();
    for (const { indexes } of kept) await disposeOf(indexes);
  }
}

// A grouped snapshot index that a claim lends to the caller of
// resumeGroupedSnapshot. That caller disposes of what it gets, but the claim
// owns this index and can keep it for the next pass, so the caller's
// disposal leaves it open, and only release closes it.
class LentGroupedSnapshotIndex extends SqliteGroupedSnapshotIndex {
  override async [Symbol.asyncDispose](): Promise<void> {}

  async release(): Promise<void> {
    await super[Symbol.asyncDispose]();
  }
}

async function disposeOf({ flat, grouped }: Indexes): Promise<void> {
  await flat?.[Symbol.asyncDispose]();
  await grouped?.release();
}

// No diff of the claim asked for an index yet.
type Unfilled = { readonly kind: 'unfilled' };
// The indexes hold a state of a diff that no commit of the claim saved.
type Ahead = { readonly kind: 'ahead'; readonly indexes: Indexes };
// The indexes equal the snapshots that checkpoint checkpointId saved.
type Mirrored = {
  readonly kind: 'mirrored';
  readonly indexes: Indexes;
  readonly checkpointId: number;
};

const unfilled: Unfilled = { kind: 'unfilled' };

const none: Indexes = { flat: undefined, grouped: undefined };

// The map states of one incremental claim of a pass, with the snapshot
// indexes of its partition. Only a snapshot diff changes the map states of a
// snapshot, and it writes each state of its index into them before the
// STATE that commits it, so each index is the committed snapshot with the
// claim's uncommitted changes over it. Each commit of the claim saves those
// changes, and then the indexes equal the checkpoint it committed. Disposed
// when the pass ends, it gives indexes that equal its last checkpoint to the
// connection's SnapshotIndexes, and disposes any other.
export class ClaimedStates<E extends Engine>
  implements PartitionStates, AsyncDisposable
{
  readonly #context: PartitionContext<CopyPosition, E>;
  readonly #indexes: SnapshotIndexes;
  #snapshot: Unfilled | Ahead | Mirrored;

  constructor(
    context: PartitionContext<CopyPosition, E>,
    indexes: SnapshotIndexes,
    snapshot: Unfilled | Mirrored,
  ) {
    this.#context = context;
    this.#indexes = indexes;
    this.#snapshot = snapshot;
  }

  state<V>(name: string, format: Format<V>): MapState<V> {
    return this.#context.state(name, format);
  }

  // The index of the snapshot of diffSnapshot in the map states: the one
  // kept from the last pass, or the one an earlier diff of this claim used,
  // else the one that fill makes from the map states.
  async snapshotIndex(
    fill: () => Promise<SnapshotIndex>,
  ): Promise<SnapshotIndex> {
    const { flat } = this.#current;
    if (flat !== undefined) return flat;
    const index = await fill();
    this.#snapshot = {
      kind: 'ahead',
      indexes: { ...this.#current, flat: index },
    };
    return index;
  }

  // The index of the grouped snapshot in the map states, as snapshotIndex
  // gives the one of diffSnapshot; fill fills a new one from the map states.
  // The claim lends it: the caller's disposal leaves it open.
  async groupedSnapshotIndex(
    fill: (index: SqliteGroupedSnapshotIndex) => Promise<void>,
  ): Promise<GroupedSnapshotIndex> {
    const { grouped } = this.#current;
    if (grouped !== undefined) return grouped;
    await using stack = new AsyncDisposableStack();
    const index = new LentGroupedSnapshotIndex();
    stack.defer(() => index.release());
    await fill(index);
    stack.move();
    this.#snapshot = {
      kind: 'ahead',
      indexes: { ...this.#current, grouped: index },
    };
    return index;
  }

  get #current(): Indexes {
    return this.#snapshot.kind === 'unfilled' ? none : this.#snapshot.indexes;
  }

  // The diff of index made a new state of it, which the next commit saves.
  advanced(index: SnapshotIndex | GroupedSnapshotIndex): void {
    const { flat, grouped } = this.#current;
    if (index !== flat && index !== grouped)
      throw new TypeError(
        'A diff advanced a snapshot index that its claim did not give',
      );
    this.#snapshot = { kind: 'ahead', indexes: this.#current };
  }

  // Commits position with the map states' changes, in write's transaction
  // when it is given (ADR 0038).
  async commit(
    position: CopyPosition,
    write: Write<E> | undefined,
  ): Promise<void> {
    const { checkpointId } = await this.#context.commit(
      position,
      write === undefined ? {} : { write },
    );
    if (this.#snapshot.kind !== 'unfilled')
      this.#snapshot = {
        kind: 'mirrored',
        indexes: this.#snapshot.indexes,
        checkpointId,
      };
  }

  async [Symbol.asyncDispose](): Promise<void> {
    const snapshot = this.#snapshot;
    this.#snapshot = unfilled;
    if (snapshot.kind === 'mirrored')
      await this.#indexes.keep(
        this.#context,
        snapshot.indexes,
        snapshot.checkpointId,
      );
    else if (snapshot.kind === 'ahead') await disposeOf(snapshot.indexes);
  }
}
