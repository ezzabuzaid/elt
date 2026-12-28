import {
  type Attributes,
  SeverityNumber,
  type Span,
  SpanKind,
  SpanStatusCode,
  context,
  trace,
} from '@opentelemetry/api';
import {
  InstrumentationBase,
  type InstrumentationConfig,
} from '@opentelemetry/instrumentation';

import { errorMessage } from '@eltjs/elt';
import {
  type Crawl,
  CrawlEnded,
  CrawlHandedOff,
  CrawlRequested,
  CrawlStarted,
  OriginBlocked,
  crawlChannels,
} from '@eltjs/sdk-web-crawler';
import {
  PageExtracted,
  pageChannels,
} from '@eltjs/source-web-pages/page-channels';
import manifest from '@eltjs/web-opentelemetry/package.json' with { type: 'json' };

import { Instruments } from './instruments.ts';

const channels = [
  crawlChannels.start,
  crawlChannels.request,
  crawlChannels.handOff,
  crawlChannels.end,
  crawlChannels.block,
  pageChannels.extract,
];

/**
 * Turns what a web crawl publishes on its diagnostics channels into
 * OpenTelemetry spans, metrics and log records, as instrumentation-undici turns
 * undici's channels into spans and metrics: a host installs it with its SDK,
 * such as NodeSDK's instrumentations.
 */
export class WebInstrumentation extends InstrumentationBase {
  // The base constructor calls _updateMetricInstruments() and enable() before
  // this class's own fields exist, so what they set is declared, not initialized.
  declare private instruments: Instruments;
  declare private listener: (message: unknown) => void;
  readonly #crawls = new Map<Crawl, Span>();
  // The last request of each open crawl: its frontier now.
  readonly #frontiers = new Map<Crawl, CrawlRequested>();
  readonly #clock: { readonly Date: { now(): number } };

  constructor(
    clock: { readonly Date: { now(): number } },
    config: InstrumentationConfig = {},
  ) {
    super(manifest.name, manifest.version, config);
    this.#clock = clock;
  }

  // The crawler and the source publish on channels, so no module is patched.
  protected override init() {
    return undefined;
  }

  protected override _updateMetricInstruments() {
    this.instruments = new Instruments(this.meter, () => [
      ...this.#frontiers.values(),
    ]);
  }

  override enable() {
    if (this.isEnabled()) return;
    super.enable();
    this.listener = (message) => this.#hear(message);
    for (const channel of channels) channel.subscribe(this.listener);
  }

  override disable() {
    if (!this.isEnabled()) return;
    super.disable();
    for (const channel of channels) channel.unsubscribe(this.listener);
    // What is open now never hears its end.
    for (const span of this.#crawls.values()) span.end();
    this.#crawls.clear();
    this.#frontiers.clear();
  }

  #hear(message: unknown) {
    if (message instanceof CrawlStarted) this.#crawlStarted(message);
    if (message instanceof CrawlRequested) this.#requested(message);
    if (message instanceof CrawlHandedOff) this.#handedOff(message);
    if (message instanceof PageExtracted) this.#extracted(message);
    if (message instanceof CrawlEnded) this.#crawlEnded(message);
    if (message instanceof OriginBlocked) this.#blocked(message);
  }

  #crawlStarted(message: CrawlStarted) {
    const attributes = {
      'elt.crawl.starts': [...message.starts],
      'elt.crawl.resumed': message.resumed,
    };
    const span = this.tracer.startSpan(
      'elt.crawl',
      { attributes },
      context.active(),
    );
    this.#crawls.set(message.crawl, span);
    this.#log(
      'INFO',
      `Crawl ${message.resumed ? 'continues' : 'starts'}: ${message.starts.join(' ')}`,
      attributes,
      span,
    );
  }

  // A request is a client span, timed by Got's timings, as OpenTelemetry's
  // HTTP client conventions name its attributes; one that the origin's record
  // served sent nothing, so it is internal. Its outcome is the answer's
  // status, and error.type for no answer or a 4xx or 5xx answer, which make
  // only a client span an error (OpenTelemetry's HTTP span status): the
  // crawl tolerates a robots.txt of 404.
  #requested(message: CrawlRequested) {
    this.#frontiers.set(message.crawl, message);
    const { outcome } = message;
    const timings = 'timings' in outcome ? outcome.timings : null;
    const url = new URL(message.url);
    const result: Attributes =
      'error' in outcome
        ? { 'error.type': errorType(outcome.error) }
        : {
            'http.response.status_code': outcome.status,
            ...(outcome.status >= 400
              ? { 'error.type': String(outcome.status) }
              : {}),
          };
    const span = this.tracer.startSpan(
      'elt.crawl.request',
      {
        kind:
          message.served === 'network' ? SpanKind.CLIENT : SpanKind.INTERNAL,
        ...(timings === null ? {} : { startTime: timings.start }),
        attributes: {
          'url.full': message.url,
          'server.address': url.hostname,
          // An origin on its scheme's port has no port in its URL.
          'server.port':
            Number(url.port) || (url.protocol === 'https:' ? 443 : 80),
          ...result,
          ...('bytes' in outcome
            ? { 'http.response.body.size': outcome.bytes }
            : {}),
          'elt.crawl.lane': message.lane,
          'elt.crawl.page': message.page,
          'elt.crawl.document': message.document,
          'elt.crawl.list': message.list,
          'elt.crawl.listing_url': message.listingUrl,
          'elt.crawl.hops': message.hops,
          'elt.crawl.served': message.served,
          'elt.crawl.waited': message.waited / 1000,
        },
      },
      within(this.#crawls.get(message.crawl)),
    );
    if ('error.type' in result && message.served === 'network')
      span.setStatus({
        code: SpanStatusCode.ERROR,
        ...('error' in outcome ? { message: errorMessage(outcome.error) } : {}),
      });
    span.end(timings?.end);
    const measured = {
      'elt.origin': url.origin,
      'elt.crawl.lane': message.lane,
      ...result,
    };
    this.instruments.requests.add(1, measured);
    // An answer that the HTTP cache gave has no timings, and a request that
    // the origin's record served waited for nothing.
    if (timings?.phases.total !== undefined)
      this.instruments.requestDuration.record(
        timings.phases.total / 1000,
        measured,
      );
    if (message.served === 'network')
      this.instruments.requestWait.record(message.waited / 1000, {
        'elt.origin': url.origin,
      });
    if ('error' in outcome)
      this.#log(
        'WARN',
        `${message.url} got no answer: ${errorMessage(outcome.error)}`,
        { 'url.full': message.url, 'elt.origin': url.origin, ...result },
        span,
      );
  }

  #handedOff(message: CrawlHandedOff) {
    this.instruments.handOffDuration.record(message.duration / 1000, {
      'elt.crawl.handoff.kind': message.kind,
    });
  }

  // The page's reading and extracting, which end as the message is published.
  #extracted(message: PageExtracted) {
    const duration = message.read + (message.extracted?.duration ?? 0);
    this.instruments.extractDuration.record(duration / 1000, {
      'elt.stream': message.stream,
    });
    const end = this.#clock.Date.now();
    this.tracer
      .startSpan(
        'elt.web.extract',
        {
          startTime: end - duration,
          attributes: {
            'url.full': message.url,
            'elt.stream': message.stream,
            'elt.web.unchanged': message.extracted === null,
            'elt.web.records': message.extracted?.records ?? 0,
          },
        },
        within(this.#crawls.get(message.crawl)),
      )
      .end(end);
  }

  // A record in the context of its span, so it carries the span's trace.
  #log(
    severity: 'INFO' | 'WARN',
    body: string,
    attributes: Attributes,
    span: Span | undefined,
  ) {
    this.logger.emit({
      severityNumber: SeverityNumber[severity],
      severityText: severity,
      body,
      attributes,
      context: within(span),
    });
  }

  // A block is the origin's, shared by every crawl of the read, so its record
  // is in the active context and not in the span of one crawl.
  #blocked(message: OriginBlocked) {
    this.instruments.blocks.add(1, { 'elt.origin': message.origin });
    const until = new Date(message.until).toISOString();
    this.#log(
      'WARN',
      `${message.origin} blocked the crawl until ${until}`,
      { 'elt.origin': message.origin, 'elt.origin.until': until },
      undefined,
    );
  }

  #crawlEnded(message: CrawlEnded) {
    const span = this.#crawls.get(message.crawl);
    span?.setAttribute('elt.crawl.complete', message.complete);
    const due =
      message.nextDue === null ? null : new Date(message.nextDue).toISOString();
    this.#log(
      'INFO',
      `Crawl ends ${message.complete ? 'complete' : 'incomplete'}${due === null ? '' : `, due again ${due}`}`,
      {
        'elt.crawl.complete': message.complete,
        ...(due === null ? {} : { 'elt.crawl.next_due': due }),
      },
      span,
    );
    span?.end();
    this.#crawls.delete(message.crawl);
    this.#frontiers.delete(message.crawl);
  }
}

// The active context, with parent as its span when there is one.
function within(parent: Span | undefined) {
  return parent === undefined
    ? context.active()
    : trace.setSpan(context.active(), parent);
}

// A name of an error with few values, as OpenTelemetry's error.type asks:
// Node's code, such as ECONNRESET, or the error's class; _OTHER otherwise.
function errorType(error: unknown) {
  if (!Error.isError(error)) return '_OTHER';
  return 'code' in error && typeof error.code === 'string'
    ? error.code
    : error.name;
}
