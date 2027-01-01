import { AsyncLocalStorage } from 'node:async_hooks';

import {
  type Attributes,
  type ContextManagementToken,
  type Counter,
  SeverityNumber,
  type Span,
  SpanStatusCode,
  context,
  trace,
} from '@opentelemetry/api';
import {
  InstrumentationBase,
  type InstrumentationConfig,
} from '@opentelemetry/instrumentation';

import {
  CopyProgress,
  type FailureType,
  PassFailed,
  PassFinished,
  PassStarted,
  PassUnrecorded,
  RefreshFailed,
  errorMessage,
  passChannels,
  passError,
  passFailureType,
  passStatus,
} from '@eltjs/elt';
import manifest from '@eltjs/elt-opentelemetry/package.json' with { type: 'json' };

const channels = [
  passChannels.start,
  passChannels.progress,
  passChannels.finish,
  passChannels.unrecorded,
  passChannels.failure,
  passChannels.refreshFailure,
];

// The severity of each record of a failure: a transient one heals by itself.
const severities = {
  transient: 'WARN',
  config: 'ERROR',
  system: 'ERROR',
} as const satisfies Record<FailureType, string>;

/**
 * Turns what the passes of a pipeline publish on their diagnostics channels
 * into OpenTelemetry spans, metrics and log records, as instrumentation-undici
 * turns undici's channels into spans and metrics: a host installs it with its
 * SDK, such as NodeSDK's instrumentations.
 */
export class EltInstrumentation extends InstrumentationBase {
  // The base constructor calls _updateMetricInstruments() and enable() before
  // this class's own fields exist, so what they set is declared here and set
  // there, as instrumentation-undici sets its histogram and subscriptions
  // (contrib 47ab4c2def, undici.ts:68-156).
  declare private committedRecords: Counter;
  declare private pass: AsyncLocalStorage<PassStarted>;
  declare private listener: (message: unknown) => void;
  readonly #passes = new Map<
    PassStarted,
    {
      readonly span: Span;
      readonly attached: ContextManagementToken;
      readonly startedAt: number;
    }
  >();
  // What each running copy had committed at its last progress, so the
  // counter adds what is new; a copy that ends starts from none again.
  readonly #committed = new WeakMap<CopyProgress['copy'], number>();
  // The clock that times a pass, and dates the spans which no message times: a
  // host gives globalThis, the clock of its SDK's spans.
  readonly #clock: {
    readonly Date: { now(): number };
    readonly performance: { now(): number };
  };

  constructor(
    clock: {
      readonly Date: { now(): number };
      readonly performance: { now(): number };
    },
    config: InstrumentationConfig = {},
  ) {
    super(manifest.name, manifest.version, config);
    this.#clock = clock;
  }

  // elt publishes on channels, so no module is patched.
  protected override init() {
    return undefined;
  }

  protected override _updateMetricInstruments() {
    this.committedRecords = this.meter.createCounter(
      'elt.copy.records.committed',
      {
        description: 'The records that the destination committed, by copy.',
        unit: '{record}',
      },
    );
  }

  override enable() {
    if (this.isEnabled()) return;
    super.enable();
    // The pipeline runs each pass in the stores bound to its start, so the
    // store holds the pass in every message that the pass publishes.
    this.pass = new AsyncLocalStorage();
    passChannels.start.bindStore(this.pass);
    this.listener = (message) => this.#hear(message);
    for (const channel of channels) channel.subscribe(this.listener);
  }

  override disable() {
    if (!this.isEnabled()) return;
    super.disable();
    passChannels.start.unbindStore(this.pass);
    for (const channel of channels) channel.unsubscribe(this.listener);
    // What is open now never hears its end.
    // No dispose of an open pass's token here: it would restore the context of
    // disable()'s caller, not of the pass.
    for (const { span } of this.#passes.values()) span.end();
    this.#passes.clear();
  }

  #hear(message: unknown) {
    if (message instanceof PassStarted) this.#passStarted(message);
    if (message instanceof CopyProgress) this.#progressed(message);
    if (message instanceof PassFinished) this.#passFinished(message);
    if (message instanceof PassUnrecorded) this.#passUnrecorded(message);
    if (message instanceof PassFailed) this.#passFailed(message);
    if (message instanceof RefreshFailed) this.#refreshFailed(message);
  }

  #passStarted(message: PassStarted) {
    const attributes = { 'elt.connection': message.connection.name };
    const span = this.tracer.startSpan(
      'elt.pass',
      { attributes },
      context.active(),
    );
    const attached = context.attach(trace.setSpan(context.active(), span));
    this.#passes.set(message, {
      span,
      attached,
      startedAt: this.#clock.performance.now(),
    });
    this.#log({
      eventName: 'elt.pass.start',
      severity: 'INFO',
      body: `Connection ${message.connection.name} began a pass`,
      attributes,
      span,
    });
  }

  #progressed(message: CopyProgress) {
    const { copy, committed, status } = message;
    this.committedRecords.add(
      committed.count - (this.#committed.get(copy) ?? 0),
      {
        'elt.connection': message.connection.name,
        'elt.stream': copy.from.name,
      },
    );
    if (status === 'running') this.#committed.set(copy, committed.count);
    else this.#committed.delete(copy);
  }

  #passFinished({ connection, outcomes }: PassFinished) {
    const started = this.pass.getStore();
    if (started === undefined) return;
    const pass = this.#passes.get(started);
    if (pass === undefined) return;
    this.#passes.delete(started);
    pass.attached.dispose();
    const { span } = pass;
    const status = passStatus(outcomes);
    const failureType = passFailureType(outcomes);
    const error = passError(outcomes);
    const attributes = {
      'elt.connection': connection.name,
      'elt.pass.status': status,
      'elt.pass.duration':
        (this.#clock.performance.now() - pass.startedAt) / 1000,
      'elt.pass.records.committed': outcomes.reduce(
        (sum, { count }) => sum + count,
        0,
      ),
      'elt.pass.copies': outcomes.map(({ copy, count, deleted, failures }) => ({
        stream: copy.from.name,
        status: failures.length === 0 ? 'complete' : 'incomplete',
        committed: count,
        deleted,
      })),
      ...(failureType === null ? {} : { 'elt.failure_type': failureType }),
    };
    this.#log({
      eventName: 'elt.pass.finish',
      severity: failureType === null ? 'INFO' : severities[failureType],
      body: `Connection ${connection.name} ended its pass: ${status}${error === null ? '' : `. ${error}`}`,
      attributes,
      span,
    });
    span.setAttributes(attributes);
    // A cancelled pass can hold failures too, and it is no error.
    if (failureType !== null && error !== null)
      span.setStatus({ code: SpanStatusCode.ERROR, message: error });
    span.end();
  }

  // A pass that ended with no record in its sync history: its span ends as an
  // error, with why.
  #passUnrecorded({ connection, end }: PassUnrecorded) {
    const started = this.pass.getStore();
    if (started === undefined) return;
    const pass = this.#passes.get(started);
    this.#passes.delete(started);
    pass?.attached.dispose();
    const span = pass?.span;
    const attributes = {
      'elt.connection': connection.name,
      ...(end.kind === 'broken' ? {} : { 'elt.failure_type': end.failureType }),
    };
    this.#log({
      eventName: 'elt.pass.unrecorded',
      severity: end.kind === 'broken' ? 'ERROR' : severities[end.failureType],
      body: `Connection ${connection.name} ended a pass that its sync history did not record: ${errorMessage(end.error)}`,
      attributes,
      span,
      exception: end.error,
    });
    span?.setAttributes(attributes);
    span?.setStatus({
      code: SpanStatusCode.ERROR,
      message: errorMessage(end.error),
    });
    span?.end();
  }

  // A connection that made no pass, such as one that its validation stopped,
  // failed outside any pass: its pass is a span of no length.
  #passFailed(message: PassFailed) {
    const now = this.#clock.Date.now();
    const span = this.tracer.startSpan(
      'elt.pass',
      {
        startTime: now,
        attributes: {
          'elt.connection': message.connection.name,
          'elt.failure_type': message.failureType,
        },
      },
      context.active(),
    );
    span.setStatus({
      code: SpanStatusCode.ERROR,
      message: errorMessage(message.error),
    });
    span.end(now);
    this.#log({
      eventName: 'elt.pass.failure',
      severity: severities[message.failureType],
      body: `Connection ${message.connection.name} made no pass: ${errorMessage(message.error)}`,
      attributes: {
        'elt.connection': message.connection.name,
        'elt.failure_type': message.failureType,
      },
      span,
      exception: message.error,
    });
  }

  // A refresh that a commit asked for runs in the async context of its pass, so
  // the record is in that pass's trace.
  #refreshFailed({ dataset, error, failureType }: RefreshFailed) {
    this.#log({
      eventName: 'elt.refresh.failure',
      severity: severities[failureType],
      body: `Derived dataset ${dataset} did not refresh: ${errorMessage(error)}`,
      attributes: { 'elt.dataset': dataset, 'elt.failure_type': failureType },
      exception: error,
    });
  }

  // A record in the context of its span, so it carries the span's trace.
  #log({
    eventName,
    severity,
    body,
    attributes,
    span,
    exception,
  }: {
    readonly eventName: string;
    readonly severity: 'INFO' | 'WARN' | 'ERROR';
    readonly body: string;
    readonly attributes: Attributes;
    readonly span?: Span | undefined;
    readonly exception?: unknown;
  }) {
    this.logger.emit({
      eventName,
      severityNumber: SeverityNumber[severity],
      severityText: severity,
      body,
      attributes,
      context: within(span),
      ...(exception === undefined ? {} : { exception }),
    });
  }
}

// The active context, with parent as its span when there is one.
function within(parent: Span | undefined) {
  return parent === undefined
    ? context.active()
    : trace.setSpan(context.active(), parent);
}
