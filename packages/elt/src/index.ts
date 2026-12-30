export { Catalog } from './core/catalog.ts';
export type { PipelineClock } from './core/clock.ts';
export type { ConfiguredCopy, ConnectionCopy } from './core/configured-copy.ts';
export { Connection } from './core/connection.ts';
export { Copy, type CopyOutcome, type CopyResult } from './core/copy.ts';
export {
  type OutputRow,
  type PreparedOutputs,
  type StoredOutput,
  type TableOutputRow,
  computedColumns,
  partsView,
  refreshComputed,
  refuseTakenColumns,
  reservedColumns,
  reusedRow,
} from './core/computed-refresh.ts';
export type {
  ChangeLog,
  InputLog,
  InputMark,
  OutputLog,
} from './core/computed-position.ts';
export {
  CopyConfiguration,
  type CopyModes,
  type DedupPolicy,
} from './core/copy-configuration.ts';
export type { Deduplication } from './core/deduplication.ts';
export {
  Destination,
  type DestinationSyncMode,
  type Destinations,
  type Load,
} from './core/destination.ts';
export {
  CompositeDataset,
  type DeclaredDataset,
} from './core/composite-dataset.ts';
export {
  type DatasetFailure,
  DerivedDataset,
  DerivedDatasetError,
  DerivedDatasetsError,
  type DerivedDestination,
  type Reads,
  type RefreshTrigger,
  knownReads,
} from './core/derived-dataset.ts';
export { computedDefinition } from './core/computed-definition.ts';
export {
  type DerivedLineage,
  type LineageRow,
  LineageStore,
  type OpenLineage,
  type RecordedLineage,
  type Taken,
  lineageRow,
  storedLineage,
} from './core/derived-lineage.ts';
export { type DerivedCounts, DerivedStatus } from './core/derived-status.ts';
export { type DocumentFile, DocumentParser } from './core/document-parser.ts';
export { TextDocumentParser } from './core/text-document-parser.ts';
export { DocumentText } from './core/document-text.ts';
export { EscalatedFailure } from './core/escalated-failure.ts';
export { Claim } from './core/claim.ts';
export { TakenError } from './core/taken-error.ts';
export {
  type LoadedRow,
  Rule,
  type RuleColumn,
  type RuleColumns,
  type RuleResult,
  type RuleValues,
  UniformRule,
  rowText,
} from './core/rule.ts';
export {
  TableRule,
  type TableRuleResult,
  UniformTableRule,
} from './core/table-rule.ts';
export { RowRule } from './core/row-rule.ts';
export { UnidentifiedInput } from './core/unidentified.ts';
export {
  CopyProgress,
  PassFailed,
  PassFinished,
  PassStarted,
  PassUnrecorded,
  RefreshFailed,
  passChannels,
  type UnrecordedEnd,
  UpstreamChanged,
} from './core/pass-channels.ts';
export { FileContent } from './core/file-content.ts';
export { fileExtension } from './core/file-extension.ts';
export { FileRead, FileReference } from './core/file-read.ts';
export { FileStorage, StoredFileMissingError } from './core/file-storage.ts';
export { isCalendarDate } from './core/formats/calendar-date-format.ts';
export {
  type DeclaredFormat,
  declaredFormat,
} from './core/formats/declared-format.ts';
export { Int64Format } from './core/formats/int64-format.ts';
export { LocalTimestampFormat } from './core/formats/local-timestamp-format.ts';
export { isTimestamp } from './core/formats/timestamp-format.ts';
export { freeName } from './core/free-name.ts';
export { Identifiers } from './core/identifiers.ts';
export { lossless, wellFormed } from './core/lossless-json.ts';
export { type Partition, readPartitions } from './core/partition.ts';
export {
  type Pass,
  Pipeline,
  PipelineError,
  WatchError,
  type WatchEvent,
} from './core/pipeline.ts';
export {
  type NumberedStore,
  type Numbering,
  type Position,
  numbering,
  parsePosition,
  positionsAfter,
  readingExpiry,
  readingNumber,
  staleness,
} from './core/position.ts';
export { type ReaderRelation, readerCatalog } from './core/reader-relation.ts';
export {
  type ReloadMode,
  type StoredFit,
  StoredRowsRefusedError,
  afterRefusal,
  reloadMode,
} from './core/reload-mode.ts';
export {
  type Reloads,
  SomePartitions,
  WholeStream,
  wholeStream,
} from './core/reloads.ts';
export { StreamChangeError } from './core/stream-change.ts';
export {
  type FieldSchema,
  type ListFieldSchema,
  type OpenObjectFieldSchema,
  type Properties,
  type RecordDraft,
  type ScalarFieldSchema,
  type ScalarSchema,
  type SchemaRecord,
  type StreamSchema,
  type StructFieldSchema,
  validateRecords,
} from './core/record-validation.ts';
export {
  diffGroupedSnapshot,
  diffSnapshot,
  type FailedGroup,
  type KeptGroup,
  type ResumedGroupedSnapshot,
  resumeGroupedSnapshot,
  type SnapshotDiffOptions,
} from './core/snapshot.ts';
export {
  type ChangesStreamDeclaration,
  type IterableChangeSignal,
  type IterableChangesContext,
  type IterableReadContext,
  type IterableRow,
  IterableSource,
  type IterableStreamDeclaration,
  type IterableTombstone,
  type IterableVersion,
  type SnapshotStreamDeclaration,
} from './core/iterable-source.ts';
export type { DatasetIndex, VectorMetric } from './core/dataset-index.ts';
export {
  type DeleteMessage,
  type ExtractionCoverage,
  type FailureType,
  type JsonValue,
  type KeyValue,
  type ListedPartition,
  type PartitionStates,
  type ReadMessage,
  type ReadStates,
  type RecordMessage,
  type ResetMessage,
  type ResumedPartition,
  Source,
  type SourceMessage,
  type SourceReadOptions,
  type StateMessage,
  StreamStatus,
} from './core/source.ts';
export type { Upstream, UpstreamWriter } from './core/upstream.ts';
export { fileSystemFailureType } from './core/file-system-failure-type.ts';
export {
  type ChangeSignal,
  type Check,
  Gauge,
  TargetGauge,
} from './core/change-signal.ts';
export { Stream, type SyncMode } from './core/stream.ts';
export { Target, targetFileReads } from './core/target.ts';
export {
  type SchemaColumn,
  requireDescribed,
  schemaColumns,
} from './core/schema-columns.ts';
export {
  type StoredColumnShape,
  changedShapes,
} from './core/shapes/changed-shapes.ts';
export { type KeptColumns, keptColumns } from './core/kept-columns.ts';
export { FieldShape } from './core/shapes/field-shape.ts';
export { ListShape } from './core/shapes/list-shape.ts';
export { OpenShape } from './core/shapes/open-shape.ts';
export {
  ScalarShape,
  type SchemaColumnType,
} from './core/shapes/scalar-shape.ts';
export type { NestedShape, Shape } from './core/shapes/shape.ts';
export { type StructField, StructShape } from './core/shapes/struct-shape.ts';
export {
  type DeduplicationColumns,
  deduplicationColumns,
} from './core/deduplication-columns.ts';
export {
  type DescribedColumn,
  describeTarget,
  type TargetDescription,
} from './core/target-description.ts';
export {
  type Clearing,
  type DeleteOperation,
  type FieldValues,
  type LoadFailure,
  type Stage,
  TargetOwnedError,
  type WriteCount,
  type WriteOperation,
  Writer,
} from './core/writer.ts';
export {
  checkedUpstream,
  copyStatus,
  type DeclaredCopy,
  errorMessage,
  type HistoryStop,
  passError,
  passFailureType,
  passStatus,
  passUpstreams,
  type RecordedPass,
  type RecordedUpstream,
  recordedFailure,
  type StreamCheck,
  SyncHistory,
  type SyncStatus,
} from './state/sync-history.ts';
export { refreshView } from './core/view-refresh.ts';
export {
  type Currency,
  type PassState,
  type PassStatus,
  type StreamPassStatus,
  type StreamStatusRow,
  type SyncStatusRow,
  combinedPass,
  recordedPassStatus,
  recordedStreamStatus,
} from './state/pass-status.ts';
export {
  derivedLineageRelation,
  syncHistoryRelations,
} from './state/sync-history-relations.ts';
export {
  type DerivedDatasetStatus,
  type DerivedStatusRow,
  type DerivedStatuses,
  type TracedDerivedStatuses,
  recordedDerivedStatuses,
  tracedDerivedStatuses,
} from './state/derived-dataset-status.ts';
export { DatabaseFiles } from './storage/database-files.ts';
export { LocalFiles } from './storage/local-files.ts';
