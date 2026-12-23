import type { DerivedStatus } from './derived-status.ts';

// Publishes a view, which appears once its query compiles, so a reader never
// finds a view that fails. Until a copy of the pipeline has made each
// relation it reads, and each derived dataset before it that it reads has
// appeared, it waits, as dbt skips a model whose upstream model was skipped:
// missing gives the relation that the store's error names, or undefined, and
// awaited holds the relations that the copies and the earlier datasets make,
// both as the store names them. While it waits, withdraw removes the view of
// its name that an earlier declaration made, as dbt drops a model's relation,
// so a view after it that reads it waits too, never reads the old one. Any
// other error, also one of withdraw, is the view's own failure, which its
// status records.
export async function refreshView({
  publish,
  missing,
  awaited,
  withdraw,
  status,
  signal,
}: {
  readonly publish: () => Promise<void>;
  readonly missing: (error: unknown) => string | undefined;
  readonly awaited: ReadonlySet<string>;
  readonly withdraw: () => Promise<void>;
  readonly status: DerivedStatus;
  readonly signal: AbortSignal | undefined;
}): Promise<void> {
  await status.record(
    async () => {
      try {
        await publish();
      } catch (error) {
        const relation = missing(error);
        if (relation === undefined || !awaited.has(relation)) throw error;
        await withdraw();
        await status.waiting();
        return;
      }
      await status.current();
    },
    { signal },
  );
}
