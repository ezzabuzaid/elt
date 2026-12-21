import type { RecordDraft } from '@eltjs/elt';
import type { HistoryItem } from '@eltjs/sdk-apple-safari';

import type { Profiled, SafariScan } from '../safari-scan.ts';
import { SafariStream, iso, safariFields } from '../safari-stream.ts';

const { profileId, nullableText, ordinal, boolean } = safariFields;
const countList = { type: 'integer', minimum: 0 } as const;

const properties = {
  profileId,
  id: {
    ...safariFields.integer,
    description:
      'History.db history_items.id; historyVisits.itemId and historyItemTags.itemId refer to it within the same profile.',
  },
  url: { ...safariFields.text, description: 'The page URL, unique per item.' },
  domainExpansion: {
    ...nullableText,
    description:
      'The part of the host Safari matches typed text against beyond the registrable domain, such as a subdomain; NULL when Safari recorded none.',
  },
  visitCount: {
    ...ordinal,
    description: 'Visits Safari counts for this URL across its history.',
  },
  visitCountScore: {
    ...safariFields.integer,
    description:
      'Safari ranking score derived from recent visits, used for suggestions and Top Sites.',
  },
  dailyVisitCounts: {
    type: 'array',
    items: countList,
    description:
      'Per-day values Safari stores for ranking, as stored (daily_visit_counts). They are weighted, not raw visit counts (a single visit reads 20), and Safari does not store which day the list starts on or its order.',
  },
  weeklyVisitCounts: {
    type: ['array', 'null'],
    items: countList,
    description:
      'Per-week values Safari stores for ranking, as stored (weekly_visit_counts), weighted like dailyVisitCounts; NULL until Safari has recorded any.',
  },
  autocompleteTriggers: {
    type: ['array', 'null'],
    items: { type: 'string' },
    description:
      'Typed prefixes that the user completed to this URL in the address field; NULL when none were recorded.',
  },
  statusCode: {
    ...safariFields.nullableInteger,
    description:
      'HTTP status Safari recorded for the last load; NULL when it recorded none (stored as 0).',
  },
  derivedCountsStale: {
    ...boolean,
    description:
      'Whether Safari marked visitCountScore and the count lists for recomputation.',
  },
  lastVisitedAt: {
    ...safariFields.timestamp,
    description:
      "The URL's latest visit in this profile's History.db. Safari removes the URL once that visit passes its history setting.",
  },
} as const;

export class HistoryItemsStream extends SafariStream<
  typeof properties,
  Profiled<HistoryItem>
> {
  readonly name = 'historyItems';
  readonly store = 'history';
  readonly primaryKey = ['profileId', 'id'];
  override readonly expiresBy = 'lastVisitedAt';
  readonly jsonSchema = {
    type: 'object',
    description:
      'One source record per URL in Safari history (History.db history_items), with the visit counts Safari ranks it by. Safari removes a URL with its last visit, without a deletion; its row stays. Relationships name streams in this source, not physical destination tables.',
    properties,
    required: Object.keys(properties),
  } as const;

  override horizon(scan: SafariScan): string {
    return scan.history.horizon;
  }

  protected rows(scan: SafariScan): Iterable<Profiled<HistoryItem>> {
    return scan.history.profiles
      .values()
      .flatMap((profile) =>
        profile.items().map((row) => ({ profileId: profile.profileId, row })),
      );
  }

  protected record({
    profileId,
    row,
  }: Profiled<HistoryItem>): RecordDraft<typeof properties> {
    return {
      profileId,
      id: row.id,
      url: row.url,
      domainExpansion: row.domainExpansion,
      visitCount: row.visitCount,
      visitCountScore: row.visitCountScore,
      dailyVisitCounts: row.dailyVisitCounts(),
      weeklyVisitCounts: row.weeklyVisitCounts(),
      autocompleteTriggers: row.autocompleteTriggers(),
      statusCode: row.statusCode,
      derivedCountsStale: row.derivedCountsStale,
      lastVisitedAt: iso(row.lastVisitedAt),
    };
  }
}
