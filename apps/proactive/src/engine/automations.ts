import {
  CheckpointFencedError,
  CheckpointStore,
  ConsumerGroup,
  type Format,
  type PartitionContext,
} from '@zukhruf/checkpoint';
import { PostgresDatabase } from '@zukhruf/database/postgres';
import { Command, ExitError } from '@zukhruf/process';
import { PostgresDeclaration } from '@zukhruf/schema-drift/postgres';
import type postgres from 'postgres';

import { Eca, type Rule, type Warehouse } from '@eltjs/eca';
import { postgresSession } from '@eltjs/elt-postgresql';

import type { Automation } from './automation.ts';

type Act = (signal: AbortSignal) => Promise<string>;

// An automation as an eca rule, named for its checkpoint.
type Named = Rule<postgres.Sql, Act> & { readonly name: string };

// An automation of one run, with the partition that the run claimed for it.
type Claimed = Named & {
  readonly context: PartitionContext<string, 'postgres'>;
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

// The schema proactive, where the checkpoint store makes the tables of the
// cursors at its first claim. The host applies it before a run.
export const cursors = new PostgresDeclaration(['CREATE SCHEMA proactive'], {
  name: '@eltjs/proactive/cursors',
  ledgerSchema: 'proactive',
});

// Runs the automations over one warehouse. Each automation is an eca
// condition, and its rule gives each match with the automation's act bound
// to it, so a match is a command the loop runs, and eca stays unaware of
// actions. The cursor of each automation is the position of its checkpoint
// in the schema proactive, by the name it was added with, so a restart goes
// on where the last run stopped.
export class Automations {
  readonly #eca: Eca<postgres.Sql, Act>;
  readonly #cursors: postgres.Sql;
  readonly #osascript: string;
  readonly #rules = new Map<string, Named>();

  constructor({
    warehouse,
    cursors,
    osascript = '/usr/bin/osascript',
  }: {
    warehouse: Warehouse<postgres.Sql>;
    // A session that may write in the schema proactive, where the host
    // applied cursors.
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
    const group = new ConsumerGroup(
      'proactive',
      new CheckpointStore(
        new PostgresDatabase(postgresSession(this.#cursors), {
          schema: 'proactive',
        }),
      ),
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
          const run = await new Command(
            this.#osascript,
            [
              ...['-e', 'on run argv'],
              '-e',
              'display notification (item 1 of argv) with title "Proactive"',
              ...['-e', 'end run'],
              receipt,
            ],
            { name: 'osascript', env: process.env, clock: globalThis },
          ).run();
          if (run.exitCode !== 0) throw new ExitError('osascript', run);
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
  context: PartitionContext<string, 'postgres'>,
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
