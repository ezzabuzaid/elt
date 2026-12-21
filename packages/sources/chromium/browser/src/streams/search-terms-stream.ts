import type { RecordDraft } from '@eltjs/elt';
import type { HistorySearchTerm } from '@eltjs/sdk-chromium-history';

import type { ChromiumScan, Profiled } from '../chromium-scan.ts';
import { WholeStoreStream, chromiumFields } from '../chromium-stream.ts';

const properties = {
  profileId: chromiumFields.profileId,
  id: {
    ...chromiumFields.integer,
    description:
      "The keyword_search_terms row's rowid, the only identity History keeps for a search; a VACUUM can renumber it.",
  },
  keywordId: {
    ...chromiumFields.integer,
    description:
      'The search engine the user searched with, as the browser numbers it in its Web Data. The browser keeps one row for each search engine and results page, but History does not enforce it.',
  },
  urlId: {
    ...chromiumFields.integer,
    description:
      'The results page of the search; refers to historyItems.id of the same profile.',
  },
  term: {
    ...chromiumFields.text,
    description: 'What the user typed, as typed.',
  },
  normalizedTerm: {
    ...chromiumFields.text,
    description: 'The term in lower case with its spaces collapsed.',
  },
} as const;

export class SearchTermsStream extends WholeStoreStream<
  typeof properties,
  Profiled<HistorySearchTerm>
> {
  readonly name = 'searchTerms';
  readonly store = 'history';
  readonly description =
    'Each search the user made from the address bar, with the results page it opened. A search goes with its results page.';
  readonly properties = properties;
  readonly primaryKey = ['profileId', 'id'];

  // expires: whether the browser removes old history.
  constructor(expires: boolean) {
    super(expires ? ({ row }) => row.expiresAt : undefined);
  }

  protected rows(scan: ChromiumScan) {
    return scan.history.searchTerms();
  }

  protected record({
    profileId,
    row,
  }: Profiled<HistorySearchTerm>): RecordDraft<typeof properties> {
    return {
      profileId,
      id: row.id,
      keywordId: row.keywordId,
      urlId: row.urlId,
      term: row.term,
      normalizedTerm: row.normalizedTerm,
    };
  }
}
