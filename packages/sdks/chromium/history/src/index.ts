export { StoreUnavailableError } from '@eltjs/sdk-macos-app-database';
export {
  type ChromiumHistory,
  type HistoryDownload,
  type HistorySearchTerm,
  type HistoryUrl,
  type HistoryVisit,
  type IdRange,
  type IdRangeDigest,
  type VisitContext,
  chromiumHistoryLastWrite,
  chromiumHistoryVersion,
  openChromiumHistory,
} from './chromium-history.ts';
export {
  type TransitionQualifier,
  type TransitionType,
  transitionQualifierNames,
  transitionTypes,
} from './page-transition.ts';
