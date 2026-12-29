import { hash } from 'node:crypto';

import { Cond, ErrGroup } from '@zukhruf/async';
import type { Engine } from '@zukhruf/checkpoint';
import { Vector } from '@zukhruf/vectors';

import { type InputRows, ReadInputs } from './computed-inputs.ts';
import {
  type ChangeLog,
  type IdentifiedRule,
  type InputLog,
  fromPosition,
} from './computed-position.ts';
import type { MakingTrigger, RefreshTrigger } from './derived-dataset.ts';
import type { DerivedStatus } from './derived-status.ts';
import { EscalatedFailure } from './escalated-failure.ts';
import type { Rule, RuleColumns, RuleValues } from './rule.ts';
import { TableRule } from './table-rule.ts';
import { UnidentifiedInput } from './unidentified.ts';

// The columns a computed dataset keeps on every output row beside its rule's
// own, with what readers read of each.
export const computedColumns = {
  input_hash:
    'SHA-256 of the input the row was made from; the row is made again when its input changes.',
  rule: 'What made the row, such as the parser of its format or the model; the row is made again when that changes. unsupported: the rule does not handle the input.',
  status:
    'computed: the rule made the row. empty: the rule found nothing to keep, such as a photo without words. failed: the rule failed, or the store refused a value of the row, error says why, and the refresh after the passes tries again, at most once for each pass.',
  error: 'Why the rule failed. NULL unless status is failed.',
};

// The columns a parts table keeps beside the table rule's own, with what
// readers read of each.
export const partColumns = {
  seq: 'The order of the part in its input, from 0.',
};

// The view that readers query the parts of a computed dataset through,
// <dataset>_parts: what it holds, and each column in table order with what
// readers read of it: the key, the part columns, the content columns and the
// place columns of the rule.
export function partsView({
  dataset,
  description,
  rule,
}: {
  readonly dataset: string;
  readonly description: string;
  readonly rule: Pick<
    TableRule<unknown, RuleColumns, RuleColumns, readonly string[]>,
    'key' | 'output' | 'place'
  >;
}): {
  readonly name: string;
  readonly description: string;
  readonly columns: readonly {
    readonly name: string;
    readonly description: string;
  }[];
} {
  return {
    name: `${dataset}_parts`,
    description: `The parts of ${dataset}, one row for each part of an input, in order: ${description}`,
    columns: [
      rule.key,
      ...Object.entries(partColumns).map(([name, about]) => ({
        name,
        description: about,
      })),
      ...[rule.output, rule.place].flatMap((group) =>
        Object.entries(group).map(([name, column]) => ({
          name,
          description: column.description,
        })),
      ),
    ],
  };
}

// The names that no column of the rule may take, since the tables and the
// histories of the dataset keep them: the key, the computed columns, the part
// columns of a table rule, the commit that last wrote a row and the hash of
// its values in each table, and the commit that replaced a row in each
// history. A destination compares a rule column with each name as its store
// compares two names.
export function reservedColumns<Input>(
  rule:
    | Rule<Input, RuleColumns, readonly string[]>
    | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>,
): readonly string[] {
  return [
    rule.key.name,
    ...Object.keys(computedColumns),
    ...(rule instanceof TableRule ? Object.keys(partColumns) : []),
    'committed_in',
    '_elt_row_hash',
    'replaced_in',
  ];
}

// Refuses a column of the rule, of either group of a table rule, whose name
// is one of reserved or the name of another column of the rule, as key
// gives the form two names share when the store takes them for one.
// reserved holds reservedColumns(rule) and each other column that the
// destination keeps in the tables of the dataset.
export function refuseTakenColumns<Input>({
  dataset,
  rule,
  reserved,
  key,
}: {
  readonly dataset: string;
  readonly rule:
    | Rule<Input, RuleColumns, readonly string[]>
    | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
  readonly reserved: readonly string[];
  readonly key: (name: string) => string;
}): void {
  const taken = new Map(reserved.map((column) => [key(column), column]));
  for (const column of [
    ...Object.keys(rule.output),
    ...(rule instanceof TableRule ? Object.keys(rule.place) : []),
  ]) {
    const other = taken.get(key(column));
    if (other !== undefined)
      throw new TypeError(
        `Computed dataset ${dataset} cannot have the column ${column}: the dataset already has the column ${other}`,
      );
    taken.set(key(column), column);
  }
}

// What a refresh compares of a stored output row.
export type StoredOutput = {
  readonly inputHash: string;
  readonly rule: string;
  readonly status: string;
  // The commit that last wrote the row.
  readonly committedIn: number;
};

// The columns that each output row has, whatever the rule made.
type OutputHead = {
  readonly key: string;
  readonly inputHash: string;
  readonly rule: string;
};

// An output row with nothing made: empty, or a rule failure with why.
export type UnmadeRow = OutputHead &
  (
    | { readonly status: 'empty'; readonly error: null }
    | { readonly status: 'failed'; readonly error: string }
  );

// One output row of a Rule that a refresh writes: only a computed row has
// values.
export type OutputRow =
  | (OutputHead & {
      readonly status: 'computed';
      readonly error: null;
      readonly values: RuleValues<RuleColumns>;
    })
  | UnmadeRow;

// One output row of a TableRule that a refresh writes: only a computed row
// has parts, one or more, each the values of its content and place columns.
// The index of a part in the parts of its row is its seq. The destination
// keeps no other part of its key.
export type TableOutputRow =
  | (OutputHead & {
      readonly status: 'computed';
      readonly error: null;
      readonly parts: readonly [
        RuleValues<RuleColumns>,
        ...RuleValues<RuleColumns>[],
      ];
    })
  | UnmadeRow;

// The row that a destination reads back of a stored output for a refresh to
// reuse: an empty row, or a computed row with the values that a Rule made or
// the parts that a TableRule made. Any other row, such as a failed one, or a
// computed row of a table rule with no parts, is null: the refresh makes it.
export function reusedRow(
  stored: StoredOutput & { readonly key: string },
  made: { readonly values: RuleValues<RuleColumns> },
): OutputRow | null;
export function reusedRow(
  stored: StoredOutput & { readonly key: string },
  made: { readonly parts: readonly RuleValues<RuleColumns>[] },
): TableOutputRow | null;
export function reusedRow(
  { key, inputHash, rule, status }: StoredOutput & { readonly key: string },
  made:
    | { readonly values: RuleValues<RuleColumns> }
    | { readonly parts: readonly RuleValues<RuleColumns>[] },
): OutputRow | TableOutputRow | null {
  const head = { key, inputHash, rule };
  if (status === 'empty') return { ...head, status, error: null };
  if (status !== 'computed') return null;
  if ('values' in made)
    return { ...head, status, error: null, values: made.values };
  const [first, ...rest] = made.parts;
  return first === undefined
    ? null
    : { ...head, status, error: null, parts: [first, ...rest] };
}

// The output table of a computed dataset once its refresh prepared it, as its
// destination keeps it. Each write is one commit, and a row with the values
// that the stored row has keeps its commit.
export type PreparedOutputs<Row> = {
  // The stored row of each key that reuse gave prepare, with its values or
  // its parts, read before prepare removed a row and before the refresh wrote
  // one.
  readonly reused: ReadonlyMap<string, Row>;
  // Writes the rows of the inputs that the rule does not handle, all in one
  // commit, and nothing for no rows.
  storeAll(rows: readonly UnmadeRow[]): Promise<void>;
  // Writes rows, of one call or of many, and takes settled inputs off the
  // pending count of the dataset's status in the same commit.
  settle(rows: readonly Row[], settled: number): Promise<void>;
  // How many output rows have each status that some row has.
  counts(): Promise<ReadonlyMap<string, number>>;
  // Why the store refused a value of the rows that a failed write held, as
  // its error says, when the failure is one that a row's value can cause,
  // such as a data exception of Postgres; null for each other failure, such
  // as a lost connection, which fails the refresh.
  refused(error: unknown): string | null;
};

// Brings the output table to its declaration, reads the stored rows that the
// refresh reuses and removes each row whose key is not in keys. reuse gets
// each stored row, also of a key with no input, before prepare removes any,
// and gives the keys of the rows to read, computed or empty.
type PrepareOutputs<Row> = (
  keys: ReadonlySet<string>,
  reuse: (stored: ReadonlyMap<string, StoredOutput>) => ReadonlySet<string>,
) => Promise<PreparedOutputs<Row>>;

// Removes, for a clear, each stored row but those that were made of an input of
// inputs, which has the hash of each input by its key. One commit removes the
// rows and their parts, and forgets them: the history of the dataset keeps none
// of its rows, and each position before that commit expires, as for the rows of
// a copy that a clear empties (ADR 0023). It also forgets the rows that a
// refresh before the clear moved into the history. Tables of another
// declaration keep no row. Gives how many rows of each status stay, or null
// when no refresh made the dataset yet; then it makes nothing.
type ForgetOutputs = (
  inputs: ReadonlyMap<string, string>,
) => Promise<ReadonlyMap<string, number> | null>;

type Refresh<Compute, Row, Logged extends InputLog, E extends Engine> = {
  readonly rule: Compute;
  readonly rows: InputRows;
  readonly prepare: PrepareOutputs<Row>;
  readonly forget: ForgetOutputs;
  readonly status: DerivedStatus;
  readonly trigger: RefreshTrigger;
  readonly signal: AbortSignal | undefined;
  // The change log of the inputs, by which a refresh ends current at once
  // while no input and no output changed since the last refresh that ended
  // current (ADR 0046); null while an input keeps no log of its changes, such
  // as a view, so each refresh reads every input.
  readonly log: ChangeLog<Logged, E> | null;
};

type RuleRefresh<Input, Logged extends InputLog, E extends Engine> = Refresh<
  Rule<Input, RuleColumns, readonly string[]>,
  OutputRow,
  Logged,
  E
>;

type TableRuleRefresh<
  Input,
  Logged extends InputLog,
  E extends Engine,
> = Refresh<
  TableRule<Input, RuleColumns, RuleColumns, readonly string[]>,
  TableOutputRow,
  Logged,
  E
>;

// Brings the outputs of a computed dataset in step with its inputs, as pgai's
// vectorizer keeps an embedding beside each row: prepare makes the table
// match its declaration, removes each row whose input is gone and gives the
// others; then the rule makes each row whose input or rule changed, and a
// refresh after the passes also tries failed rows again. The passes try each
// input at most once, so a failing rule is asked once a pass. A rule's
// failure on one input is that row's; it never fails the load. rows reads
// the inputs, or gives false while a relation that the dataset reads is gone:
// the dataset waits with what it made, as a view waits. The refresh keeps
// what rows gave on disk, not in the heap, so its heap grows with the keys
// of the inputs and the rule's batch, not with the inputs (ADR 0051). Each
// other failure, also one of rows or of the rule's fingerprint, is the
// dataset's own, which its status records. A value that does not fit its
// column, such as a vector of other dimensions, fails its row, and so does a
// value that the store refuses, such as a NUL in a key of Postgres. The kind
// of the rule sets what a computed row holds: the values of a Rule, or the
// parts of a TableRule. With a change log, a refresh keeps its position after
// it ends current, and the next one ends current at once while no input and no
// output changed since (ADR 0046).
// An output is a function of its input hash and its rule identity, so a key
// whose input a stored computed or empty row of another key already holds
// takes that row, also when that key's input is gone or changes in the same
// refresh, and the rule makes each other input once for all its keys (ADR
// 0039).
// For a clear it only removes the rows whose input is gone or changed. It asks
// the rule for no output and no identity, so a model that cannot be reached
// does not keep the rows (ADR 0063).
export async function refreshComputed<
  Input,
  Logged extends InputLog,
  E extends Engine,
>(
  refresh: RuleRefresh<Input, Logged, E> | TableRuleRefresh<Input, Logged, E>,
): Promise<void> {
  const { log, rule, status, trigger, signal } = refresh;
  await status.record(
    async () => {
      if (trigger.kind === 'clear') {
        await forgetCleared(refresh);
        return;
      }
      const making = { ...refresh, trigger };
      // With no change log, no position says which rows this rule made.
      if (log === null)
        await compare(making, {
          fingerprint: await rule.fingerprint(),
          provenance: () => 'unknown',
        });
      else
        await fromPosition({ ...making, log }, (identified) =>
          compare(making, identified),
        );
    },
    { signal },
  );
}

// Removes each output whose input a clear took or changed. While a relation
// that the dataset reads is gone, nothing tells what an output was made of, so
// none stays.
async function forgetCleared<Input, Logged extends InputLog, E extends Engine>({
  rule,
  rows,
  forget,
  status,
}:
  | RuleRefresh<Input, Logged, E>
  | TableRuleRefresh<Input, Logged, E>): Promise<void> {
  using inputs = new ReadInputs<Input>(rule);
  const read = await inputs.fill(rows);
  const hashes = new Map(
    inputs.entries().map(({ key, input }) => [key, hashed(input)]),
  );
  const left = await forget(hashes);
  if (left === null) return;
  if (!read) {
    await status.waiting();
    return;
  }
  const kept = left.values().reduce((sum, count) => sum + count, 0);
  await status.cleared({
    ...counts(left, hashes.size),
    pending: hashes.size - kept,
  });
}

// The hash of an input, by which a refresh tells whether the stored row of its
// key was made of it.
function hashed(input: unknown): string {
  return hash('sha256', JSON.stringify(input));
}

// A refresh that makes outputs, so one that no clear asked for.
type Making<Of extends { readonly trigger: RefreshTrigger }> = Of & {
  readonly trigger: MakingTrigger;
};

// Compares the outputs with every input. Gives whether each output is then what
// this rule makes, which none is known to be while a relation that the dataset
// reads is gone.
async function compare<Input, Logged extends InputLog, E extends Engine>(
  refresh:
    | Making<RuleRefresh<Input, Logged, E>>
    | Making<TableRuleRefresh<Input, Logged, E>>,
  identified: IdentifiedRule,
): Promise<boolean> {
  using inputs = new ReadInputs<Input>(refresh.rule);
  if (!(await inputs.fill(refresh.rows))) {
    refresh.trigger.leavesForeignRow();
    await refresh.status.waiting();
    return false;
  }
  if (ofTableRule(refresh)) {
    const { rule } = refresh;
    return await update({ ...refresh, identified }, inputs, (head, result) =>
      'parts' in result
        ? partsRow(rule, head, result.parts)
        : unmade(head, result),
    );
  }
  const { rule } = refresh;
  return await update({ ...refresh, identified }, inputs, (head, result) =>
    'value' in result
      ? valuesRow(rule.output, head, result.value)
      : unmade(head, result),
  );
}

// A TableRule is no Rule, so the kind of the rule gives the kind of the rows
// that prepare takes.
function ofTableRule<Input, Logged extends InputLog, E extends Engine>(
  refresh:
    | Making<RuleRefresh<Input, Logged, E>>
    | Making<TableRuleRefresh<Input, Logged, E>>,
): refresh is Making<TableRuleRefresh<Input, Logged, E>> {
  return refresh.rule instanceof TableRule;
}

// What both kinds of rule have, by which a refresh asks them.
type Computes<Input, Result> = {
  readonly batch: number;
  readonly concurrency: number;
  identity(input: Input): Promise<string | UnidentifiedInput | null>;
  compute(
    inputs: readonly Input[],
    signal?: AbortSignal,
  ): Promise<readonly (Result | { readonly gone: true })[]>;
};

// The address of an output: the hash of its input and the rule identity that
// made it. An output is a function of its address (ADR 0005), so a stored
// output answers every input of its address, under any key (ADR 0039).
function address(inputHash: string, rule: string): string {
  return `${inputHash}\0${rule}`;
}

async function update<Input, Result, Row extends OutputHead>(
  {
    rule,
    prepare,
    status,
    trigger,
    signal,
    identified,
  }: {
    readonly rule: Computes<Input, Result>;
    readonly prepare: PrepareOutputs<Row>;
    readonly status: DerivedStatus;
    readonly trigger: MakingTrigger;
    readonly signal: AbortSignal | undefined;
    readonly identified: IdentifiedRule;
  },
  inputs: ReadInputs<Input>,
  made: (head: OutputHead, result: Result | { readonly error: string }) => Row,
): Promise<boolean> {
  // The identity of each input, in the order of the inputs. The rule reads
  // rule.concurrency of them at a time, as it computes, so a rule that reads
  // a stored file's head waits one round trip for a group of files, not one
  // for each file. A failed read stops the group taking more, and the refresh
  // fails with the first failure once the reads in flight end. Each input
  // leaves the heap once its identity is read: a call reads its input again.
  const addressed: {
    readonly key: string;
    readonly inputHash: string;
    readonly answer: string | UnidentifiedInput | null;
  }[] = [];
  await ErrGroup.run(
    { limit: rule.concurrency, signal: undefined },
    async (reads) => {
      for (const [index, { key, input }] of inputs
        .entries()
        .map((entry, index) => [index, entry] as const)) {
        if (signal?.aborted === true) break;
        await reads.go(async () => {
          // The caller's stop can come while the read waits for a place.
          if (signal?.aborted === true) return;
          const inputHash = hashed(input);
          const answer = await rule.identity(input);
          addressed[index] = { key, inputHash, answer };
        });
      }
    },
  );
  if (signal?.aborted) return false;
  const unsupported: UnmadeRow[] = [];
  const due: OutputHead[] = [];
  // The key of a stored row that holds each address, computed or empty. A
  // failed row says nothing of what the rule makes, and a row of an input
  // that the rule does not handle was made by no rule.
  const holders = new Map<string, string>();
  // False once the refresh leaves a row that this rule may not have made. The
  // refresh then keeps no position, as the next one would end current over it.
  let allOwn = true;
  // The due keys whose stored row is not of this rule and this input.
  const replaced = new Set<string>();
  const outputs = await prepare(
    new Set(addressed.map(({ key }) => key)),
    (stored) => {
      for (const [key, row] of stored)
        if (
          (row.status === 'computed' || row.status === 'empty') &&
          row.rule !== 'unsupported'
        )
          holders.set(address(row.inputHash, row.rule), key);
      for (const { key, inputHash, answer } of addressed) {
        const before = stored.get(key);
        const unidentified = answer instanceof UnidentifiedInput;
        const identity = unidentified ? answer.identity : answer;
        const ownRow =
          before?.inputHash === inputHash && before.rule === identity;
        // The same input and the same rule still make the output that the row
        // holds, also while the rule cannot identify the input (ADR 0053).
        if (
          unidentified &&
          !ownRow &&
          before?.inputHash === inputHash &&
          (before.status === 'computed' || before.status === 'empty')
        ) {
          const provenance = identified.provenance(before);
          if (provenance !== 'unknown') {
            if (provenance === 'assumed') {
              allOwn = false;
              trigger.leavesForeignRow();
            }
            continue;
          }
        }
        // A rule that does not handle the input keeps what it made before.
        if (identity === null) {
          if (before?.status === 'computed') continue;
          if (before?.rule === 'unsupported' && before.inputHash === inputHash)
            continue;
          unsupported.push({
            key,
            inputHash,
            rule: 'unsupported',
            status: 'empty',
            error: null,
          });
          continue;
        }
        // A failed input waits for the refresh after the passes.
        if (ownRow && (before.status !== 'failed' || trigger.kind === 'commit'))
          continue;
        // The passes try each input, as it is now, at most once: the refresh
        // after them leaves what a commit refresh of the same passes tried.
        const attempt = `${key}\0${inputHash}\0${identity}`;
        if (trigger.tried.has(attempt)) {
          allOwn &&= ownRow;
          if (before !== undefined && !ownRow) trigger.leavesForeignRow();
          continue;
        }
        if (trigger.kind === 'commit') trigger.tried.add(attempt);
        if (before !== undefined && !ownRow) replaced.add(key);
        due.push({ key, inputHash, rule: identity });
      }
      return new Set(
        due.flatMap(({ inputHash, rule: identity }) => {
          const holder = holders.get(address(inputHash, identity));
          return holder === undefined ? [] : [holder];
        }),
      );
    },
  );
  // The rows of the inputs that the rule does not handle go in one commit, so
  // a refresh waits for one commit, not one for each row. A stop before it
  // writes none of them, and the next refresh writes them.
  if (signal?.aborted) return false;
  await isolated({
    rows: unsupported,
    settled: unsupported.length,
    write: (rows) => outputs.storeAll(rows),
    refused: (error) => outputs.refused(error),
    failed: (head, error) => unmade(head, { error }),
  });
  await status.refreshing({
    ...counts(await outputs.counts(), addressed.length),
    pending: due.length,
  });
  // An input whose address a stored row holds takes that row under its own
  // key, as a content-addressed cache answers; the others group by address,
  // so the rule makes each address once and its result settles every key of
  // the group.
  const reused: Row[] = [];
  // A group holds every due key of one address, so it has at least one.
  const groups = new Map<string, [OutputHead, ...OutputHead[]]>();
  for (const entry of due) {
    const at = address(entry.inputHash, entry.rule);
    const holder = holders.get(at);
    const row = holder === undefined ? undefined : outputs.reused.get(holder);
    if (row !== undefined) reused.push({ ...row, key: entry.key });
    else {
      const group = groups.get(at);
      if (group === undefined) groups.set(at, [entry]);
      else group.push(entry);
    }
  }
  // A write that the store refuses for a value of one row writes the rows
  // one at a time, so only that row fails.
  const settle = (rows: readonly Row[], settled: number) =>
    isolated({
      rows,
      settled,
      write: (taken, settles) => outputs.settle(taken, settles),
      refused: (error) => outputs.refused(error),
      failed: (head, error) => made(head, { error }),
    });
  for (let next = 0; next < reused.length; next += rule.batch) {
    if (signal?.aborted) return false;
    const rows = reused.slice(next, next + rule.batch);
    await settle(rows, rows.length);
  }
  const work = [...groups.values()];
  // A group of calls, each taking the next batch once a place frees, so a
  // slow call holds only its place. A call hands its rows to the writer and
  // frees its place, so the next call computes while the writer commits
  // (ADR 0041). A call that fails, or whose hand finds that a commit failed,
  // stops the group taking more, and the calls beside it finish. An
  // escalated failure of any call is the refresh's, so a failure of another
  // call or of a commit beside it does not hide it (ADR 0037).
  // The group does not take the caller's signal, as its stop is no failure:
  // the refresh reads the signal after the group.
  const writer = new GroupCommit<Row>({ settle, queue: rule.concurrency });
  const failures: unknown[] = [];
  await ErrGroup.run(
    { limit: rule.concurrency, signal: undefined },
    async (calls) => {
      for (
        let next = 0;
        next < work.length && signal?.aborted !== true;
        next += rule.batch
      ) {
        const batch = work.slice(next, next + rule.batch);
        await calls.go(async () => {
          // The caller's stop can come while the call waits for a place.
          if (signal?.aborted === true) return;
          try {
            const results = await rule.compute(
              batch.map(([{ key }]) => inputs.input(key)),
              signal,
            );
            await writer.hand(
              batch.flatMap((group, index) => {
                const result = results[index];
                if (result === undefined || isGone(result)) {
                  if (group.some(({ key }) => replaced.has(key))) {
                    allOwn = false;
                    trigger.leavesForeignRow();
                  }
                  return [];
                }
                return group.map(({ key, inputHash, rule: identity }) =>
                  made({ key, inputHash, rule: identity }, result),
                );
              }),
              batch.reduce((settled, group) => settled + group.length, 0),
            );
          } catch (error) {
            failures.push(error);
            calls.stop();
          }
        });
      }
    },
  );
  // The refresh ends once the writer is done with every hand, also after a
  // stop or a failure of a call.
  try {
    await writer.drain();
  } catch (error) {
    failures.push(error);
  }
  if (failures.length > 0)
    throw (
      failures.find((failure) => failure instanceof EscalatedFailure) ??
      failures[0]
    );
  if (signal?.aborted === true) return false;
  await status.current({
    ...counts(await outputs.counts(), addressed.length),
    pending: 0,
    rule: identified.fingerprint,
  });
  return allOwn;
}

// Writes rows, and settles settled inputs with them. When the store refused a
// value of one of them, as refused tells from the failure of the write, it
// writes them one at a time, as the JDBC sink of Kafka Connect retries a
// failed batch one record at a time, and a row that the store refuses is
// stored failed, with the store's error: one row that the store cannot hold
// fails alone, not every row beside it (poison-message isolation). Each row
// settles one input, and the last one also the inputs that gave no row. Each
// other failure, also one of the write of a failed row, is the refresh's.
async function isolated<Row extends OutputHead>({
  rows,
  settled,
  write,
  refused,
  failed,
}: {
  readonly rows: readonly Row[];
  readonly settled: number;
  readonly write: (rows: readonly Row[], settled: number) => Promise<void>;
  readonly refused: (error: unknown) => string | null;
  readonly failed: (head: OutputHead, error: string) => Row;
}): Promise<void> {
  try {
    await write(rows, settled);
    return;
  } catch (error) {
    const why = refused(error);
    const [row, ...others] = rows;
    if (why === null || row === undefined) throw error;
    if (others.length === 0) {
      const { key, inputHash, rule } = row;
      await write([failed({ key, inputHash, rule }, why)], settled);
      return;
    }
  }
  for (const [index, row] of rows.entries())
    await isolated({
      rows: [row],
      settled: index === rows.length - 1 ? settled - index : 1,
      write,
      refused,
      failed,
    });
}

// The rows of one call, and how many inputs they settle.
type Hand<Row> = { readonly rows: readonly Row[]; readonly settled: number };

// What the writer does: nothing; a commit, with the hands that came since it
// began, which the next commit takes; or nothing more, as a commit failed.
type WriterState<Row> =
  | { readonly kind: 'idle' }
  | { readonly kind: 'committing'; readonly next: Hand<Row>[] }
  | { readonly kind: 'failed'; readonly reason: unknown };

// Commits the rows that the calls of a refresh hand it, one commit at a time,
// each commit with every hand that came while the commit before it ran: the
// group commit of the Postgres WAL writer, which flushes in one write the
// records of each transaction that committed during the flush before. A
// hand waits for no commit, so its call frees its place at once. It waits
// only while queue hands already wait for the next commit, as the send of a
// Kafka producer blocks while its buffer is full, so the rows in memory stay
// bounded by the calls that run (ADR 0041).
class GroupCommit<Row> {
  readonly #settle: (rows: readonly Row[], settled: number) => Promise<void>;
  readonly #queue: number;
  // Broadcast at each change of the state.
  readonly #changed = new Cond();
  #state: WriterState<Row> = { kind: 'idle' };

  constructor({
    settle,
    queue,
  }: {
    readonly settle: (rows: readonly Row[], settled: number) => Promise<void>;
    readonly queue: number;
  }) {
    this.#settle = settle;
    this.#queue = queue;
  }

  // Gives the rows of one call, and how many inputs they settle, to the next
  // commit. Once a commit failed, it rejects with that failure, and the rows
  // are not written.
  async hand(rows: readonly Row[], settled: number): Promise<void> {
    for (;;) {
      const state = this.#state;
      if (state.kind === 'failed') throw state.reason;
      if (state.kind === 'idle') {
        void this.#commit([{ rows, settled }]);
        return;
      }
      if (state.next.length < this.#queue) {
        state.next.push({ rows, settled });
        return;
      }
      await this.#changed.wait({ signal: undefined });
    }
  }

  // Ends once every handed row is committed, or rejects with the failure of
  // a commit.
  async drain(): Promise<void> {
    for (let state = this.#state; state.kind !== 'idle'; state = this.#state) {
      if (state.kind === 'failed') throw state.reason;
      await this.#changed.wait({ signal: undefined });
    }
  }

  // Commits hands, then the hands that came while it ran, until none came.
  async #commit(hands: readonly Hand<Row>[]): Promise<void> {
    for (let taken = hands; taken.length > 0;) {
      const next: Hand<Row>[] = [];
      this.#state = { kind: 'committing', next };
      this.#changed.broadcast();
      try {
        await this.#settle(
          taken.flatMap(({ rows }) => rows),
          taken.reduce((sum, { settled }) => sum + settled, 0),
        );
      } catch (reason) {
        this.#state = { kind: 'failed', reason };
        this.#changed.broadcast();
        return;
      }
      taken = next;
    }
    this.#state = { kind: 'idle' };
    this.#changed.broadcast();
  }
}

// An input that was gone before the rule read it gets no row.
function isGone(result: unknown): result is { readonly gone: true } {
  return typeof result === 'object' && result !== null && 'gone' in result;
}

// The row of an input with nothing made: empty, or the rule's failure.
function unmade(
  head: OutputHead,
  result: { readonly empty: true } | { readonly error: string },
): UnmadeRow {
  return 'error' in result
    ? { ...head, status: 'failed', error: result.error }
    : { ...head, status: 'empty', error: null };
}

// The row of a Rule's value, or its failure when a value does not fit.
function valuesRow(
  columns: RuleColumns,
  head: OutputHead,
  values: RuleValues<RuleColumns>,
): OutputRow {
  const misfit = misfits(columns, values);
  return misfit === undefined
    ? { ...head, status: 'computed', error: null, values }
    : { ...head, status: 'failed', error: misfit };
}

// The row of a TableRule's parts, or the failure of the input when a value of
// a part does not fit its column.
function partsRow(
  rule: Pick<
    TableRule<unknown, RuleColumns, RuleColumns, readonly string[]>,
    'output' | 'place'
  >,
  head: OutputHead,
  parts: readonly [RuleValues<RuleColumns>, ...RuleValues<RuleColumns>[]],
): TableOutputRow {
  for (const [seq, values] of parts.entries()) {
    const misfit = misfits(rule.output, values) ?? misfits(rule.place, values);
    if (misfit !== undefined)
      return { ...head, status: 'failed', error: `Part ${seq}: ${misfit}` };
  }
  return { ...head, status: 'computed', error: null, parts };
}

// Why a value does not fit its column, for the first value that does not:
// an integer column takes a safe integer, which each destination keeps
// exactly, and a vector column a vector of its dimensions.
function misfits(
  columns: RuleColumns,
  values: RuleValues<RuleColumns>,
): string | undefined {
  for (const [name, column] of Object.entries(columns)) {
    const value = values[name];
    if (value === undefined) continue;
    if (column.type === 'integer' && !Number.isSafeInteger(value))
      return `The column ${name} takes a safe integer, and the rule gave ${value instanceof Vector ? 'a vector' : String(value)}.`;
    if (
      column.type === 'vector' &&
      value instanceof Vector &&
      value.dimensions !== column.dimensions
    )
      return `The column ${name} takes a vector of ${column.dimensions} dimensions, and the rule gave one of ${value.dimensions}.`;
  }
  return undefined;
}

// How many inputs there are, and how many output rows have each status. A
// status that no row has is absent from the counts that a GROUP BY gives.
function counts(
  byStatus: ReadonlyMap<string, number>,
  inputs: number,
): { inputs: number; computed: number; empty: number; failed: number } {
  return {
    inputs,
    computed: byStatus.get('computed') ?? 0,
    empty: byStatus.get('empty') ?? 0,
    failed: byStatus.get('failed') ?? 0,
  };
}
