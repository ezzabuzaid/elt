import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

import {
  CheckpointFencedError,
  ConsumerGroup,
  type Format,
  type PartitionContext,
} from '@zukhruf/checkpoint';
import {
  PostgresCheckpointStore,
  type PostgresSession,
  type PostgresWrite,
} from '@zukhruf/checkpoint/postgres';
import type postgres from 'postgres';

import { Eca, type Rule, type Warehouse } from '@eltjs/eca';

import type { Automation } from './automation.ts';

type Command = (signal: AbortSignal) => Promise<string>;

// An automation as an eca rule, named for its checkpoint.
type Named = Rule<postgres.Sql, Command> & { readonly name: string };

// An automation of one run, with the partition that the run claimed for it.
type Claimed = Named & {
  readonly context: PartitionContext<string, PostgresWrite>;
};

// The cursor of an eca rule is opaque text.
const cursorFormat: Format<string> = {
  version: 1,
  encode: (cursor) => cursor,
  decode: (version, json) => {
    if (version !== 1 || typeof json !== 'string')
      throw new TypeError(`A cursor of version ${version} is not a cursor`);
    return json;
  },
};

// Runs the automations over one warehouse. Each automation is an eca
// condition, and its rule gives each match with the automation's act bound
// to it, so a match is a command the loop runs, and eca stays unaware of
// actions. The cursor of each automation is the position of its checkpoint
// in the schema proactive, by the name it was added with, so a restart goes
// on where the last run stopped.
export class Automations {
  readonly #eca: Eca<postgres.Sql, Command>;
  readonly #cursors: postgres.Sql;
  readonly #osascript: string;
  readonly #rules = new Map<string, Named>();

  constructor({
    warehouse,
    cursors,
    osascript = '/usr/bin/osascript',
  }: {
    warehouse: Warehouse<postgres.Sql>;
    // A session that may create the schema proactive and write in it.
    cursors: postgres.Sql;
    osascript?: string;
  }) {
    this.#eca = new Eca({ warehouse, clock: globalThis });
    this.#cursors = cursors;
    this.#osascript = osascript;
  }

  add<Data>(name: string, automation: Automation<Data>): void {
    if (this.#rules.has(name))
      throw new TypeError(`An automation named ${name} was already added`);
    this.#rules.set(name, {
      name,
      condition: {
        async evaluate(before, after) {
          return (await automation.evaluate(before, after)).map(
            (match) => (signal: AbortSignal) => automation.act(match, signal),
          );
        },
      },
    });
  }

  // Evaluates each automation from its cursor and acts on each new match. A
  // new automation starts from now, so its first run tells nothing. An
  // automation that fails, in its condition or its action, is told on stderr
  // and counted; the others still act. A cursor the warehouse no longer
  // reads starts again from now, and is counted too, so a gap is never
  // silent. Each cursor is committed after its actions, so a run that stops
  // between them acts again rather than not at all. A newer run claims each
  // automation from this one; this run then stops at its next commit.
  // Resolves to the number of failures.
  async run(signal: AbortSignal): Promise<number> {
    await this.#cursors`CREATE SCHEMA IF NOT EXISTS proactive`;
    const group = new ConsumerGroup(
      'proactive',
      await PostgresCheckpointStore.open({
        session: sessionOf(this.#cursors),
        schema: 'proactive',
        signal,
      }),
    );
    const rules: { rule: Claimed; cursor: string }[] = [];
    for (const named of this.#rules.values()) {
      const context = await group.claim(
        { stream: named.name, partition: '0' },
        cursorFormat,
        { signal },
      );
      const cursor = context.checkpoint?.position;
      if (cursor === undefined) {
        if (!(await committed(context, await this.#eca.start(), signal)))
          return 0;
      } else rules.push({ rule: { ...named, context }, cursor });
    }
    let failures = 0;
    for await (const outcome of this.#eca.evaluate(rules)) {
      if (signal.aborted) break;
      const { name, context } = outcome.rule;
      if ('expired' in outcome) {
        failures += 1;
        process.stderr.write(
          `The automation ${name} starts again from now: ${outcome.expired}\n`,
        );
        if (!(await committed(context, await this.#eca.start(), signal)))
          return failures;
        continue;
      }
      if ('error' in outcome) {
        failures += 1;
        process.stderr.write(
          `The automation ${name} failed: ${String(outcome.error)}\n`,
        );
      }
      for (const act of outcome.matches)
        try {
          const receipt = await act(signal);
          await promisify(execFile)(this.#osascript, [
            '-e',
            'on run argv',
            '-e',
            'display notification (item 1 of argv) with title "Proactive"',
            '-e',
            'end run',
            receipt,
          ]);
        } catch (error) {
          failures += 1;
          process.stderr.write(
            `The automation ${name} failed: ${String(error)}\n`,
          );
        }
      if (!(await committed(context, outcome.cursor, signal))) return failures;
    }
    return failures;
  }
}

// Whether the cursor was committed; false when a newer run claimed the
// automation, which then owns it.
async function committed(
  context: PartitionContext<string, PostgresWrite>,
  cursor: string,
  signal: AbortSignal,
): Promise<boolean> {
  try {
    await context.commit(cursor, { signal });
    return true;
  } catch (error) {
    if (error instanceof CheckpointFencedError) return false;
    throw error;
  }
}

// The session of the checkpoint store over postgres.js.
function sessionOf(sql: postgres.Sql): PostgresSession {
  return {
    query: (text, parameters, options) =>
      queried(sql, text, parameters, options?.signal),
    transaction: async (work) => {
      await sql.begin(async (transaction) => {
        const inner: PostgresSession = {
          query: (text, parameters, options) =>
            queried(transaction, text, parameters, options?.signal),
          transaction: (nested) => nested(inner),
        };
        await work(inner);
      });
    },
  };
}

async function queried(
  sql: postgres.Sql | postgres.TransactionSql,
  text: string,
  parameters: readonly unknown[],
  signal: AbortSignal | undefined,
): Promise<readonly Record<string, unknown>[]> {
  const pending = sql.unsafe(
    text,
    parameters.map((value) => parameter(sql, value)),
  );
  const cancel = () => pending.cancel();
  signal?.addEventListener('abort', cancel, { once: true });
  try {
    return await pending;
  } finally {
    signal?.removeEventListener('abort', cancel);
  }
}

// The store sends text, numbers, bigints, booleans, null, bytes (the SHA-256
// that keys each row, a bytea) and arrays of text, numbers or bytes, for its
// ANY and unnest. The types of postgres.js leave bigint out, so a bigint goes
// as a typed int8 (oid 20), the type postgres.js gives one at run time.
function parameter(
  sql: postgres.Sql | postgres.TransactionSql,
  value: unknown,
): postgres.ParameterOrJSON<never> {
  if (typeof value === 'bigint') return sql.typed(value, 20);
  if (Array.isArray(value)) {
    const items: (string | number | Uint8Array)[] = [];
    for (const item of value)
      if (
        typeof item === 'string' ||
        typeof item === 'number' ||
        item instanceof Uint8Array
      )
        items.push(item);
      else
        throw new TypeError(
          `The checkpoint store sent an array of ${typeof item}`,
        );
    return sql.array(items);
  }
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'boolean' ||
    value instanceof Uint8Array
  )
    return value;
  throw new TypeError(`The checkpoint store sent a ${typeof value} parameter`);
}
