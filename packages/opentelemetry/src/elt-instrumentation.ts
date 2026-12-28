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
  PassFailed,
  PassFinished,
  PassStarted,
  PassUnrecorded,
  errorMessage,
  passChannels,
} from '@eltjs/elt';
import manifest from '@eltjs/elt-opentelemetry/package.json' with { type: 'json' };

const channels = [
  passChannels.start,
  passChannels.progress,
  passChannels.finish,
  passChannels.unrecorded,
  passChannels.failure,
];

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
    { readonly span: Span; readonly attached: ContextManagementToken }
  >();
  // What each running copy had committed at its last progress, so the
  // counter adds what is new; a copy that ends starts from none again.
  readonly #committed = new WeakMap<CopyProgress['copy'], number>();
  // The clock that dates the spans which no message times: a host gives
  // globalThis, the clock of its SDK's spans.
  readonly #clock: { readonly Date: { now(): number } };

  constructor(
    clock: { readonly Date: { now(): number } },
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
  }

  #passStarted(message: PassStarted) {
    const attributes = { 'elt.connection': message.connection.name };
    const span = this.tracer.startSpan(
      'elt.pass',
      { attributes },
      context.active(),
    );
    const attached = context.attach(trace.setSpan(context.active(), span));
    this.#passes.set(message, { span, attached });
    this.#log(
      'INFO',
      `Connection ${message.connection.name} began a pass`,
      attributes,
      span,
    );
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

  #passFinished(message: PassFinished) {
    const started = this.pass.getStore();
    if (started === undefined) return;
    const pass = this.#passes.get(started);
    this.#passes.delete(started);
    pass?.attached.dispose();
    const span = pass?.span;
    this.#log(
      'INFO',
      `Connection ${message.connection.name} ended its pass`,
      { 'elt.connection': message.connection.name },
      span,
    );
    const failed = message.outcomes.flatMap(({ copy, failures }) =>
      failures.length > 0 ? [copy.id ?? copy.from.name] : [],
    );
    if (failed.length > 0)
      span?.setStatus({
        code: SpanStatusCode.ERROR,
        message: `${failed.join(', ')} did not load completely`,
      });
    span?.end();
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
    this.#log(
      'ERROR',
      `Connection ${connection.name} ended a pass that its sync history did not record: ${errorMessage(end.error)}`,
      attributes,
      span,
      end.error,
    );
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
    this.#log(
      'ERROR',
      `Connection ${message.connection.name} made no pass: ${errorMessage(message.error)}`,
      {
        'elt.connection': message.connection.name,
        'elt.failure_type': message.failureType,
      },
      span,
      message.error,
    );
  }

  // A record in the context of its span, so it carries the span's trace.
  #log(
    severity: 'INFO' | 'ERROR',
    body: string,
    attributes: Attributes,
    span: Span | undefined,
    exception?: unknown,
  ) {
    this.logger.emit({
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
