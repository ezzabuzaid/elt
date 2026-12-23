# Code copied from sqlite-queue

`src/activity.ts` is a copy of the `Activity` class of zukhruf's `@zukhruf/sqlite-queue` (`packages/sqlite/queue/src/activity.ts`), which itself follows pg-boss 12.39.0 (`dist/activity.js`). It counts the work that a read has in flight, and gives `idle()` to a clock that has `attach`, such as `TestClock` of `@zukhruf/testing/clock`.

This is the second copy, so the code stays copied (Rule of Three). Make each fix in both copies, and name both files in the commit. A third copy makes the shared package due.

## Copied with a change

| sqlite-queue `src/activity.ts`  | crawler `src/activity.ts` | What changed and why                                                                                                                                                                 |
| ------------------------------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `idle()`                        | `idle()`                  | The algorithm is the same. The promise of a waiter comes from `Promise.withResolvers`.                                                                                               |
| `#counted(work)`, `track(work)` | `run(work)`               | One public method, because the crawler counts one kind of work. The work can also give a plain value, as the `read` of a reader can.                                                 |
| `attach(clock)`                 | `attach(clock)`           | It takes any clock and asks `isAttachable` of `@zukhruf/async`; it gives null for a clock with no `attach`, such as `globalThis`. It gives no `db` and `schema`: they are pg-boss's. |

## Not copied

- `query()` and `deliver()`: they stand in for the I/O of pg-boss's statements and notifications, which the crawler does not have.

## Added in the crawler

- `aside(wait)`: a wait on the clock inside counted work, which is not in flight meanwhile. A redirect of `robots.txt` waits for the delay of its origin inside the counted request (`#hop` of `src/origin-records.ts`). If that wait counted, the clock would wait for the request and the request for the clock. The other waits on the clock, and the wait for a `robots.txt` that another crawl reads, are outside counted work. The queue has no wait on the clock inside its counted work.
