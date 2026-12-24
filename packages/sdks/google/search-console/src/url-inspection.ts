import { ErrGroup, delay } from '@zukhruf/async';

import { messageOf, statusOf } from '@eltjs/google-auth';

import {
  type InspectionResult,
  type SearchConsoleApi,
  type SearchConsoleClock,
  SearchConsoleQuotaError,
  URL_INSPECTION_QUOTA,
} from './search-console-api.ts';

export type UrlInspection = {
  readonly inspectionUrl: string;
  readonly inspectedAt: string;
  // Null when Google rejected this one URL; error then says why.
  readonly result: InspectionResult | null;
  readonly error: { readonly status: number; readonly message: string } | null;
};

// A bad URL is Google's verdict on that URL alone; anything else (auth, a
// revoked property, a server fault) would fail every URL the same way.
const REJECTED_URL_STATUSES = new Set([400, 404]);

/**
 * Inspects URLs concurrently, in the given order. Each call waits seconds on
 * Google, so the group keeps `concurrency` in flight while pacing starts under
 * the per-minute ceiling; a quota refusal can then only mean the daily quota.
 * On that refusal no new call starts, the ones in flight finish, and the
 * inspections that succeeded are returned with `exhausted` set. An abort of
 * signal stops the calls in flight and the pacing waits. The pacing waits,
 * and each inspection is timed, on clock.
 */
export async function inspectUrls(
  api: SearchConsoleApi,
  siteUrl: string,
  urls: readonly string[],
  {
    concurrency,
    signal,
    clock,
  }: {
    concurrency: number;
    signal: AbortSignal | undefined;
    clock: SearchConsoleClock;
  },
): Promise<{ inspections: UrlInspection[]; exhausted: boolean }> {
  const results: (UrlInspection | undefined)[] = [];
  const starts: number[] = [];
  let exhausted = false;
  // Another call can meet the quota while this one waits for its turn.
  const isExhausted = () => exhausted;

  const pace = async (signal: AbortSignal) => {
    for (;;) {
      const now = clock.Date.now();
      while (starts.length > 0 && now - (starts[0] ?? 0) >= 60_000)
        starts.shift();
      const [oldest] = starts;
      if (
        oldest === undefined ||
        starts.length < URL_INSPECTION_QUOTA.perMinute
      ) {
        starts.push(now);
        return;
      }
      await delay(60_000 - (now - oldest), { clock, signal });
    }
  };

  // A call that fails for every URL fails the group, which aborts the calls
  // in flight. A quota refusal only ends the loop: the calls in flight finish.
  await ErrGroup.run({ limit: concurrency, signal }, async (group) => {
    for (const [index, inspectionUrl] of urls.entries()) {
      if (exhausted) return;
      await group.go(async (signal) => {
        if (isExhausted()) return;
        await pace(signal);
        if (isExhausted()) return;
        try {
          const { inspectionResult } = await api.inspect(
            siteUrl,
            inspectionUrl,
            { signal, clock },
          );
          results[index] = {
            inspectionUrl,
            inspectedAt: new Date(clock.Date.now()).toISOString(),
            result: inspectionResult ?? {},
            error: null,
          };
        } catch (error) {
          const status = statusOf(error);
          if (error instanceof SearchConsoleQuotaError) exhausted = true;
          else if (status !== undefined && REJECTED_URL_STATUSES.has(status))
            results[index] = {
              inspectionUrl,
              inspectedAt: new Date(clock.Date.now()).toISOString(),
              result: null,
              error: { status, message: messageOf(error) },
            };
          else throw error;
        }
      });
    }
  });
  return {
    inspections: results.filter(
      (inspection): inspection is UrlInspection => inspection !== undefined,
    ),
    exhausted,
  };
}
