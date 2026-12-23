import type { Connection, ConnectionCopy, Target } from '@eltjs/elt';

// The copies of the pipeline that load into the destination that holds a
// vectorizer's relations, which holds tells by the engine's own test: the
// same SQLite file, or the same Postgres database.
export function copiesInto<Into extends Target>(
  copies: readonly ConnectionCopy<Into>[],
  holds: (destination: Connection<Into>['destination']) => boolean,
): readonly ConnectionCopy<Into>[] {
  return copies.filter(({ connection }) => holds(connection.destination));
}
