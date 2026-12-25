import { errorMessage } from '../state/sync-history.ts';
import type { DestinationSyncMode } from './destination.ts';
import type { Stream } from './stream.ts';

// How a stored table compares with the one a stream needs. A target fits when
// it stores every declared column as declared, every other column that is not
// the destination's own is nullable, and its reader view, if one is stored,
// shows exactly the stream's columns and loaded_at. So a column that the
// stream no longer has makes the target stale only until the reader view is
// made again without it. A hidden target fits only with exactly the declared
// columns: a load makes it from the declaration, so one with others is a
// leftover of another shape.
export type StoredFit = 'missing' | 'stale' | 'fits';

// What a load does with its target: load into it as it is, create it, evolve
// a stored target to the stream's shape keeping its rows, open a reload into a
// new hidden target, or continue the reload the copy's last run left open.
// Any other hidden target is a leftover, which the load drops. A RESET of the
// whole stream opens a reload, and so does an overwrite whose stored target
// no longer fits.
export type ReloadMode = 'load' | 'create' | 'evolve' | 'reload' | 'continue';

// Every destination decides alike: an open reload continues into a hidden
// target that still fits, or starts over in a new one, and a stored target
// that no longer fits the stream evolves to it, which drops no column that the
// stream no longer has. An overwrite keeps none of the stored rows, so it
// reloads that target instead, as Airbyte's truncate syncs load a new table
// and swap it in, and the swap leaves such columns behind. Only the evolve
// learns whether the stored values fit, so afterRefusal decides what follows
// its refusal.
export function reloadMode({
  reloading,
  destinationSyncMode,
  target,
  hidden,
}: {
  readonly reloading: boolean;
  readonly destinationSyncMode: DestinationSyncMode;
  readonly target: StoredFit;
  readonly hidden: StoredFit;
}): ReloadMode {
  if (reloading) return hidden === 'fits' ? 'continue' : 'reload';
  if (target === 'missing') return 'create';
  if (target === 'stale') {
    const overwrites =
      destinationSyncMode === 'overwrite' ||
      destinationSyncMode === 'overwrite_dedup';
    return overwrites ? 'reload' : 'evolve';
  }
  return 'load';
}

// The evolve of a stored target failed on its stored rows (ADR 0006). A
// 'type' refusal is the engine refusing a stored value's type, or a stored row
// that holds a value of a column whose nested shape changed; a 'conflict' is
// stored rows that break a constraint of the target, a key, NOT NULL, CHECK or
// foreign key, which a reload would meet again. Any other error of the evolve
// is no StoredRowsRefusedError and keeps its own class.
export class StoredRowsRefusedError extends TypeError {
  override name = 'StoredRowsRefusedError';
  readonly refusal: 'type' | 'conflict';
  constructor(
    table: string,
    stream: string,
    refusal: 'type' | 'conflict',
    cause: unknown,
  ) {
    super(
      `The rows stored in ${table} do not fit the new shape of stream ${stream}: ${errorMessage(cause)}. Clear the copy to load it again, or change the stream so they fit.`,
      { cause },
    );
    this.refusal = refusal;
  }
}

// What a destination does when the evolve refuses the stored rows: it
// reloads a stream that lists every row, since its upstream holds every row
// the target keeps, where the rows refuse a new type or a changed nested shape
// and the load keeps no past sync's rows (ADR 0052). An append keeps the rows
// of past syncs, which the upstream may no longer hold, so it keeps the
// failure.
export function afterRefusal({
  error,
  stream,
  destinationSyncMode,
}: {
  readonly error: StoredRowsRefusedError;
  readonly stream: Stream;
  readonly destinationSyncMode: DestinationSyncMode;
}): Extract<ReloadMode, 'reload'> {
  if (
    error.refusal === 'type' &&
    stream.listsEveryRow === true &&
    destinationSyncMode !== 'append'
  )
    return 'reload';
  throw error;
}
