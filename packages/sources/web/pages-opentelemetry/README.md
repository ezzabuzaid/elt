# @eltjs/source-web-pages-opentelemetry

> **Design for review.** No code exists yet. This page is the API on paper of the split of `@eltjs/elt-opentelemetry` (backlog #11829).

Turns what a web crawl publishes on its diagnostics channels into OpenTelemetry spans, metrics and log records: `crawlChannels` of `@eltjs/sdk-web-crawler` and `pageChannels` of `@eltjs/source-web-pages`. The pass of the pipeline is not here: `@eltjs/elt-opentelemetry` makes its span.

## Install it in a host

```ts
import { NodeSDK } from '@opentelemetry/sdk-node';

import { EltInstrumentation } from '@eltjs/elt-opentelemetry';
import { WebPagesInstrumentation } from '@eltjs/source-web-pages-opentelemetry';

const sdk = new NodeSDK({
  instrumentations: [
    new EltInstrumentation(globalThis),
    new WebPagesInstrumentation(globalThis),
  ],
});
```

```ts
class WebPagesInstrumentation extends InstrumentationBase {
  constructor(clock: Clock, config?: InstrumentationConfig);
}
```

`clock` dates the spans that no message times, as in `EltInstrumentation`.

| The host registers                     | What it gets                                                                                               |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| both                                   | each crawl's span is a child of the span of its pass, as today                                             |
| only `WebPagesInstrumentation`         | the crawl's spans, metrics and records; each crawl's span is a child of the span that is active, or a root |
| only `EltInstrumentation` (a SQL host) | the span of each pass, the committed records and the pass's records; it installs no web package            |

## What moves here, and what stays

| Signal                                                                                                         | Today                      | After                                   |
| -------------------------------------------------------------------------------------------------------------- | -------------------------- | --------------------------------------- |
| span `elt.pass`, counter `elt.copy.records.committed`, the records of a pass's start and end                   | `@eltjs/elt-opentelemetry` | `@eltjs/elt-opentelemetry`              |
| spans `elt.crawl`, `elt.crawl.request`, `elt.web.extract`                                                      | `@eltjs/elt-opentelemetry` | `@eltjs/source-web-pages-opentelemetry` |
| `elt.crawl.requests`, `.request.duration`, `.request.wait`, `.handoff.duration`, `elt.web.extract.duration`    | `@eltjs/elt-opentelemetry` | `@eltjs/source-web-pages-opentelemetry` |
| `elt.origin.blocks`, `elt.crawl.frontier.pending`, `elt.crawl.frontier.held`, the records of a crawl and block | `@eltjs/elt-opentelemetry` | `@eltjs/source-web-pages-opentelemetry` |
| `dashboards/crawl.json`                                                                                        | `packages/opentelemetry`   | this package                            |

No name of a span, a metric, an attribute or a record changes. The instrumentation scope of the crawl's signals changes to this package's name; no query of the dashboard reads the scope.

## The same concept in other systems

| System                   | One instrumentation for each library                            |
| ------------------------ | --------------------------------------------------------------- |
| OpenTelemetry JS contrib | `@opentelemetry/instrumentation-<library>`, such as `-undici`   |
| OpenTelemetry Go contrib | `instrumentation/<import path>/otel<name>`, such as `otelhttp`  |
| OpenTelemetry .NET       | `OpenTelemetry.Instrumentation.<Library>`, such as `.SqlClient` |

## Who uses what

| Host                             | `EltInstrumentation` | `WebPagesInstrumentation` |
| -------------------------------- | -------------------- | ------------------------- |
| logful (context-compiler)        | yes                  | yes                       |
| startup-credits (planned, #3618) | yes                  | yes                       |
| the semantic-layer server        | yes                  | no                        |
