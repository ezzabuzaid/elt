import {
  type PostgresQueryable,
  type PostgresRow,
  quoteIdentifier,
} from '@zukhruf/sql/postgres';
import type postgres from 'postgres';

import {
  type Claim,
  type NumberedStore,
  type Numbering,
  numbering,
} from '@eltjs/elt';

import { identifier, literal } from './identifier.ts';
import { holdClaim } from './postgres-claim.ts';
import { warehouse } from './postgres-schemas.ts';
import { type Queries, fixedText } from './postgres-session.ts';

// A session, a transaction of one, or a connection reserved from one, with
// its tagged templates.
type Tagged = postgres.ISql;

// Sends one statement and gives its rows: the numbering of a commit runs on
// the postgres.js connection of a load, or in the transaction of @zukhruf/sql
// that a clear gets.
type Run = (
  text: string,
  parameters: readonly (string | number | Date)[],
) => Promise<readonly PostgresRow[]>;

// The statements of postgres.js go out as the caller awaits them, so those of
// one Promise.all take one round trip (see Statement).
const prepared =
  (sql: Queries): Run =>
  (text, parameters) =>
    sql.unsafe(text, [...parameters], fixedText);

// In _warehouse, beside the sync history, so one numbering orders the commits
// of every load of the database. Their statements are in the warehouse
// declaration (postgres-warehouse.ts).
export const epochs = `${warehouse}."_elt_epoch"`;
export const loads = `${warehouse}."_elt_loads"`;
export const commits = `${warehouse}."_elt_commits"`;
export const numbers = `${warehouse}."_elt_commit_numbers"`;

// A commit holds a transaction lock on its number from when it takes it
// until it ends, in a key space of its own. Postgres releases the locks of a
// transaction only after its commit is visible (CommitTransaction in xact.c),
// so a number whose lock is gone is a commit that a new snapshot sees, or one
// that rolled back.
const numberLock = `hashtext('elt:commit')`;
// Taking a number and locking it are two steps, which a reader must not see
// between: each commit holds this lock shared across them, and a reader holds
// it alone while it reads the numbers taken and the locks held. It is the
// readers-writer lock of Courtois, Heymans and Parnas (1971) turned around,
// with the commits as the many readers, and a commit holds it only for those
// two steps, so no commit waits for another.
const gate = `hashtextextended('elt:commit-gate', 0)`;

const letGo = `SELECT pg_advisory_unlock_shared(${gate})`;

// Gives the database its epoch, unless it has one: a declaration holds no
// rows, so the first load writes it, as Delta Lake writes the id of a table
// in the metaData of its first commit. Before it, the database has no
// numbering, as readNumbering tells. Two first loads at once both try; the
// key keeps one row.
async function giveEpoch(run: Run): Promise<void> {
  await run(
    `INSERT INTO ${epochs} ("id", "epoch")
    VALUES (1, gen_random_uuid()::text) ON CONFLICT ("id") DO NOTHING`,
    [],
  );
}

// How a Postgres database names itself in the reasons of its positions.
export const postgresDatabase: NumberedStore = {
  engine: 'Postgres',
  noun: 'database',
};

// What writes a load: a connection's pass, or a refresh of a derived dataset.
// Each runs one at a time, and a name of one never names the other.
export type LoadOwner =
  | { readonly connector: string }
  | { readonly dataset: string; readonly claim: Claim };

// The column of _elt_loads that names owner, and its name there.
function owned(owner: LoadOwner): readonly ['connector' | 'dataset', string] {
  return 'connector' in owner
    ? ['connector', owner.connector]
    : ['dataset', owner.dataset];
}

// Lets role read the positions and the readings of the database with its own
// session, as a reader that did not load does: the numbering, and nothing
// else of _warehouse. Its object names stay this module's own. The roles are
// the host's, so the host grants each one after it applies the warehouse
// declaration, as it grants anything else of its own roles.
export async function grantReading(
  queryable: PostgresQueryable,
  role: string,
  options: { readonly signal?: AbortSignal } = {},
): Promise<void> {
  const grantee = quoteIdentifier(identifier(role, 'reader role'));
  await queryable.query(
    `GRANT USAGE ON SCHEMA ${warehouse} TO ${grantee}`,
    [],
    options,
  );
  await queryable.query(
    `GRANT SELECT ON ${epochs}, ${commits}, ${loads}, ${numbers} TO ${grantee}`,
    [],
    options,
  );
}

// Records a load of owner that opens at openedAt, and gives its id. A
// connection runs one pass at a time, and a dataset one refresh, so a load of
// it that is still open is one whose process ended during it: the new load
// closes it, as the sync history of a sole writer fails such a pass.
export async function openLoad(
  sql: postgres.Sql,
  owner: LoadOwner,
  openedAt: Date,
): Promise<string> {
  const [column, name] = owned(owner);
  return sql.begin(async (transaction) => {
    // The claim before the lock of any load, and with the epoch, so it costs no
    // round trip.
    await Promise.all([
      ...('claim' in owner ? [holdClaim(transaction, owner.claim)] : []),
      giveEpoch(prepared(transaction)),
    ]);
    const [load] = await transaction<{ id: string }[]>`
      INSERT INTO ${transaction.unsafe(loads)} (${transaction(column)}, "opened_at")
      VALUES (${name}, ${openedAt}) RETURNING "id"`;
    if (load === undefined) throw new Error('The load was not recorded');
    await transaction`
      UPDATE ${transaction.unsafe(loads)} SET "closed_at" = ${openedAt}
      WHERE ${transaction(column)} = ${name} AND "closed_at" IS NULL AND "id" <> ${load.id}`;
    return load.id;
  });
}

export async function closeLoad(
  sql: Queries,
  load: string,
  closedAt: Date,
): Promise<void> {
  await close(prepared(sql), load, closedAt);
}

// Gives a row while no later load of its owner closed load. The transaction that
// asks holds that row until it ends, so no close runs beside it.
export function openRow(
  run: Run,
  load: string,
): Promise<readonly PostgresRow[]> {
  return run(
    `SELECT 1 FROM ${loads} WHERE "id" = $1 AND "closed_at" IS NULL FOR SHARE`,
    [load],
  );
}

// Whether a load of owner committed after number.
export async function committedSince(
  sql: Queries,
  owner: LoadOwner,
  number: number,
): Promise<boolean> {
  const [column, name] = owned(owner);
  const [answer] = await sql.unsafe<{ committed: boolean }[]>(
    `SELECT EXISTS (SELECT 1 FROM ${commits} AS c JOIN ${loads} AS l ON l."id" = c."load" WHERE c."number" > ${String(Math.trunc(number))} AND l."${column}" = ${literal(name)}) AS "committed"`,
  );
  return answer?.committed !== false;
}

async function close(run: Run, load: string, closedAt: Date): Promise<void> {
  await run(
    `UPDATE ${loads} SET "closed_at" = $1 WHERE "id" = $2 AND "closed_at" IS NULL`,
    [closedAt, load],
  );
}

// Takes the next number inside the transaction of a commit of load, and
// records the commit. A load that a later load of its owner closed has
// ended, and a commit after its end would move a position that readers were
// already given: the commit locks the row of its load, so a close that runs
// at the same time waits for the commit or makes it fail. alongside sends
// the commit's own first statements after the numbering's, in the same round
// trip, and gives what they read. The numbering's answers are checked first,
// so a closed load is refused before an error of alongside's statements; and
// alongside sends nothing once its statements answer.
export function commitNumber<T>(
  sql: Queries,
  load: OwnedLoad,
  committedAt: Date,
  retention: Temporal.Duration,
  alongside: () => Promise<T>,
): Promise<[number, T]> {
  return takeNumber(prepared(sql), load, committedAt, retention, alongside);
}

type OwnedLoad = { readonly load: string; readonly owner: LoadOwner };

async function takeNumber<T>(
  run: Run,
  { load, owner }: OwnedLoad,
  committedAt: Date,
  retention: Temporal.Duration,
  alongside: () => Promise<T>,
): Promise<[number, T]> {
  // The numbering's statements go out together and run in order in the
  // commit's transaction, which fails with the first of them that fails. The
  // commit's row takes the number from the session's currval, so it needs
  // no answer first, and it is written only for an open load, so a closed
  // one gets the refusal below rather than the error of its foreign key.
  const numbering = Promise.all([
    run(`SELECT pg_advisory_lock_shared(${gate})`, []),
    run(
      `SELECT "number", pg_advisory_xact_lock(${numberLock}, "number")
      FROM (SELECT nextval(${literal(numbers)})::integer AS "number") AS "next"`,
      [],
    ),
    run(letGo, []),
    openRow(run, load),
    run(
      `INSERT INTO ${commits} ("number", "load", "committed_at")
      SELECT currval(${literal(numbers)}), "id", $1::timestamptz FROM ${loads}
      WHERE "id" = $2 AND "closed_at" IS NULL`,
      [committedAt, load],
    ),
    retained(run, committedAt, retention),
  ]);
  // alongside's statements answer after the numbering's, so a refusal of a
  // closed load comes before any failure of theirs, such as DDL that a later
  // load of the owner already ran. Its failure is awaited only once the
  // load is known to be open.
  const reading = alongside();
  reading.catch(() => {});
  const [, [taken], , [open], , [epoch]] = await numbering;
  if (taken === undefined) throw new Error('No commit number was taken');
  if (open === undefined)
    throw new Error(
      'connector' in owner
        ? `A later load of connection ${owner.connector} closed this load, so it cannot commit; a connection runs one pass at a time`
        : `A later refresh of dataset ${owner.dataset} closed this one, so it cannot commit; a dataset refreshes one at a time`,
    );
  const read = await reading;
  await retain(run, epoch);
  return [Number(taken.number), read];
}

// The newest commit older than the retention window at at, and min_valid,
// which retain decides from.
function retained(run: Run, at: Date, retention: Temporal.Duration) {
  const cutoff = new Date(at.getTime() - retention.total('milliseconds'));
  return run(
    `SELECT (SELECT coalesce(max("number"), 0) FROM ${commits} WHERE "committed_at" < $1) AS "older", "min_valid"
    FROM ${epochs}`,
    [cutoff],
  );
}

// Applies the retention inside a commit's transaction, as Delta Lake expires
// its log at a checkpoint: the newest position whose commit is older than the
// window becomes min_valid. It is a position, so the newest position stays
// readable while a pass stays open longer than the window. Each writer then
// deletes the rows of its own target's history that only readings before it
// read. One numbering serves every destination of the database, so the
// shortest retention among them decides.
//
// The numbering then keeps no commit before min_valid and no closed load left
// with none, so it holds only what a reading still reads: min_valid is a
// position, so each load that has a commit before it ends at or before it,
// and keeps min_valid's own commit, whose committed_at a reading there reads.
// A committed_in of a row only compares with numbers, and needs no commit
// row. An open load keeps its row with or without commits. Commits of other
// connectors run at the same time, so min_valid only moves forward: the row
// of the epoch is locked until the commit that moved it ends, and a commit
// that read an older min_valid before that finds it moved and deletes nothing.
async function retain(run: Run, row: PostgresRow | undefined): Promise<void> {
  if (row === undefined) return;
  const older = Number(row.older);
  const minValid = Number(row.min_valid);
  if (older <= minValid) return;
  const numbered = await numberingThrough(run, older);
  const expired = numbered?.ends.at(-1);
  if (expired === undefined || expired <= minValid) return;
  const moved = await run(
    `UPDATE ${epochs} SET "min_valid" = $1, "expired_by" = 'retention'
    WHERE "min_valid" < $1 RETURNING 1`,
    [expired],
  );
  if (moved.length === 0) return;
  await run(`DELETE FROM ${commits} WHERE "number" < $1`, [expired]);
  await run(
    `DELETE FROM ${loads} AS l
    WHERE l."closed_at" IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM ${commits} AS c WHERE c."load" = l."id")`,
    [],
  );
}

// Lets go of the gate that a commit holds while it takes its number. A commit
// that failed between taking the gate and letting it go left it held by the
// session, which outlives the transaction; letting go of a lock the session
// does not hold only warns.
export async function releaseGate(sql: Queries): Promise<void> {
  await sql.unsafe(letGo, [], fixedText);
}

// The number of a change that is a load of one commit, such as a clear,
// taken inside the caller's transaction: the load opens, commits and closes
// in it. It is not a pass, so it leaves the open loads of its connector open.
export async function commitOnce(
  transaction: PostgresQueryable,
  connector: string,
  at: Date,
  retention: Temporal.Duration,
): Promise<number> {
  const run: Run = (text, parameters) => transaction.query(text, parameters);
  await giveEpoch(run);
  const [opened] = await run(
    `INSERT INTO ${loads} ("connector", "opened_at")
    VALUES ($1, $2) RETURNING "id"`,
    [connector, at],
  );
  if (opened === undefined) throw new Error('The load was not recorded');
  const load = String(opened.id);
  const [number] = await takeNumber(
    run,
    { load, owner: { connector } },
    at,
    retention,
    async () => undefined,
  );
  await close(run, load, at);
  return number;
}

// Makes each position before the commit changedIn expire, inside that
// commit, for by: a change of type that is not a widening, or a clear that
// forgets the rows it removes.
export async function expireBefore(
  transaction: PostgresQueryable,
  changedIn: number,
  by: 'type' | 'clear',
): Promise<void> {
  await transaction.query(expiring(String(Math.trunc(changedIn)), by), []);
}

// As expireBefore, as the text of a statement, with changedIn an integer
// expression, such as takenNumber.
export function expiring(changedIn: string, by: 'type' | 'clear'): string {
  return `UPDATE ${epochs} SET "min_valid" = ${changedIn}, "expired_by" = ${literal(by)} WHERE "min_valid" < ${changedIn}`;
}

// The number the transaction's commit took, in a statement sent after the
// numbering's: nextval set the session's currval.
export const takenNumber = `currval(${literal(numbers)})::integer`;

// The newest number that the sequence gave out, also to a commit that did not
// end.
const newest = `(SELECT CASE WHEN "is_called" THEN "last_value" ELSE 0 END::integer FROM ${numbers})`;

// The epoch and min_valid of the numbering, and the newest number it gave out.
export async function numberingNow(
  sql: Queries,
): Promise<Pick<Numbering, 'epoch' | 'minValid'> & { newest: number }> {
  const [row] = await sql.unsafe<
    { epoch: string; min_valid: number; newest: number }[]
  >(`SELECT "epoch", "min_valid", ${newest} AS "newest" FROM ${epochs}`);
  if (row === undefined) throw new Error('The database has no epoch');
  return { epoch: row.epoch, minValid: row.min_valid, newest: row.newest };
}

// The high-water mark of the numbering, or null when the database has none.
export async function settledMark(sql: postgres.Sql): Promise<number | null> {
  try {
    return await sql.begin((transaction) => settledIn(transaction));
  } catch (error) {
    if (Error.isError(error) && 'code' in error && error.code === '42P01')
      return null;
    throw error;
  }
}

// The high-water mark of the numbering, in the transaction sql runs in, which
// takes no snapshot before it. pg_locks is not read in a snapshot, so a
// reader takes the mark first and its snapshot after: each commit at or
// below the mark has ended by then, so the snapshot sees it.
export async function settledIn(sql: Queries): Promise<number> {
  await sql.unsafe(`SELECT pg_advisory_xact_lock(${gate})`, [], fixedText);
  const [mark] = await sql.unsafe<{ taken: number; held: number | null }[]>(
    `SELECT ${newest} AS "taken",
      (SELECT min("objid"::bigint)::integer FROM pg_locks
        WHERE "locktype" = 'advisory' AND "objsubid" = 2
          AND "database" = (SELECT "oid" FROM pg_database WHERE "datname" = current_database())
          AND "classid" = (${numberLock}::bigint & 4294967295)::oid) AS "held"`,
    [],
    fixedText,
  );
  if (mark === undefined) throw new Error('The sequence has no row');
  return mark.held === null ? mark.taken : mark.held - 1;
}

// The numbering as the snapshot of the transaction sql runs in sees it, with
// settled taken before the snapshot. Commits past the mark that the snapshot
// sees still reach across the ends before them.
export function numberingIn(
  sql: Queries,
  settled: number,
): Promise<Numbering | null> {
  return numberingThrough(prepared(sql), settled);
}

// What can make a position expire, as expired_by of the epoch names it.
const expirations = ['retention', 'type', 'clear'] as const;

async function numberingThrough(
  run: Run,
  settled: number,
): Promise<Numbering | null> {
  const [row] = await run(
    `SELECT "epoch", "min_valid", "expired_by" FROM ${epochs}`,
    [],
  );
  if (row === undefined) return null;
  const spans = await run(
    `SELECT min(c."number") AS "first",
      CASE WHEN l."closed_at" IS NULL THEN NULL ELSE max(c."number") END AS "last"
    FROM ${commits} AS c
    JOIN ${loads} AS l ON l."id" = c."load"
    GROUP BY l."id"`,
    [],
  );
  return numbering({
    epoch: String(row.epoch),
    minValid: Number(row.min_valid),
    expiredBy: expirations.find((by) => by === row.expired_by) ?? null,
    settled,
    spans: spans.map(({ first, last }) => ({
      first: Number(first),
      last: last === null ? null : Number(last),
    })),
  });
}

// When the commit numbered number was made, and the newest number that the
// snapshot of the transaction sql runs in sees.
export async function committedAt(
  sql: Tagged,
  number: number,
): Promise<{ readonly at: Date; readonly newest: number } | undefined> {
  const [row] = await sql<{ at: Date; newest: number }[]>`
    SELECT "committed_at" AS "at", (SELECT max("number") FROM ${sql.unsafe(commits)}) AS "newest"
    FROM ${sql.unsafe(commits)} WHERE "number" = ${number}`;
  return row;
}

// The numbering in a snapshot of its own, with the high-water mark taken
// before it, or null when the database has none.
export async function readNumbering(
  sql: postgres.Sql,
): Promise<Numbering | null> {
  const settled = await settledMark(sql);
  if (settled === null) return null;
  return sql.begin('ISOLATION LEVEL REPEATABLE READ READ ONLY', (transaction) =>
    numberingIn(transaction, settled),
  );
}
