# elt OpenTelemetry

`EltInstrumentation` turns what the passes of a pipeline publish on their diagnostics channels into OpenTelemetry spans, metrics and log records. The signals of a web crawl and their dashboard are in [`@eltjs/web-opentelemetry`](../sources/web/opentelemetry/README.md). elt does not depend on OpenTelemetry. The host installs the bridge with its SDK ([ADR 0001](./docs/adr/0001-elt-publishes-on-channels-and-one-bridge-makes-opentelemetry.md)).

```ts
import { OTLPLogExporter } from '@opentelemetry/exporter-logs-otlp-http';
import { OTLPMetricExporter } from '@opentelemetry/exporter-metrics-otlp-http';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { BatchLogRecordProcessor } from '@opentelemetry/sdk-logs';
import { PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { NodeSDK } from '@opentelemetry/sdk-node';

import { EltInstrumentation } from '@eltjs/elt-opentelemetry';

const sdk = new NodeSDK({
  serviceName: 'logful',
  traceExporter: new OTLPTraceExporter(),
  metricReaders: [
    new PeriodicExportingMetricReader({
      exporter: new OTLPMetricExporter(),
      exportIntervalMillis: 5000,
    }),
  ],
  logRecordProcessors: [
    new BatchLogRecordProcessor({ exporter: new OTLPLogExporter() }),
  ],
  instrumentations: [new EltInstrumentation(globalThis)],
});
sdk.start();
await using telemetry = new AsyncDisposableStack();
telemetry.defer(() => sdk.shutdown());
await pipeline.run();
```

- Start the SDK before the pipeline runs. The bridge records only what it hears.
- Shut the SDK down after the pipeline, also when the pipeline throws. The shutdown exports what the processors and the reader still hold. `NodeSDK` is not disposable, so `AsyncDisposableStack` runs its `shutdown()`.
- The OTLP exporters send to `http://localhost:4318` when `OTEL_EXPORTER_OTLP_ENDPOINT` is not set.
- `disable()` ends the spans of the passes that are open, and the bridge records nothing after it.

## Traces

The span of a pass is the active context of its pass, so a span that another instrumentation of the host starts in the pass, such as a SQL client's, is its child. That needs a context manager with `attach`, such as the one of `NodeSDK`; with another one the API warns once, and such spans stay roots.

| Span       | From → to                        | Attributes                                                                                                                                                                                                                                         |
| ---------- | -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `elt.pass` | `PassStarted` → `PassFinished`   | `elt.connection`, `elt.pass.status` (`succeeded`, `partial`, `failed` or `cancelled`), [the summary](#the-summary-of-a-pass), and `elt.failure_type` when the pass is `partial` or `failed`. It is an error then, with the copies and the reasons. |
| `elt.pass` | `PassStarted` → `PassUnrecorded` | `elt.connection`, and `elt.failure_type` unless the pass itself threw. An error with the reason: the sync history has no record of how the pass ended.                                                                                             |
| `elt.pass` | `PassFailed`, no length          | `elt.connection`, `elt.failure_type`. An error with the reason.                                                                                                                                                                                    |

### The summary of a pass

The record `elt.pass.finish` and the span hold what the pass did, so a host that samples its traces or sends no metrics still has it for every pass. These are the facts of Airbyte's sync summary that elt knows: it counts no bytes.

| Attribute                    | Value                                                                                                                                            |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `elt.pass.duration`          | How long the pass took, in seconds                                                                                                               |
| `elt.pass.records.committed` | The records that all its copies committed                                                                                                        |
| `elt.pass.copies`            | A list with one object for each copy: its `stream`, its `status` (`complete` or `incomplete`), and the records that it `committed` and `deleted` |

## Metrics

| Instrument                   | Kind    | Attributes                     |
| ---------------------------- | ------- | ------------------------------ |
| `elt.copy.records.committed` | counter | `elt.connection`, `elt.stream` |

## Log records

A record of a pass is in the trace of its span, so a backend links the record and the span. A refresh has no span: when the commit of a pass asked for it, its record is in the trace of that pass.

| Event name            | When                                                                | Severity                                                             | Attributes                                       |
| --------------------- | ------------------------------------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------ |
| `elt.pass.start`      | a pass starts                                                       | INFO                                                                 | `elt.connection`                                 |
| `elt.pass.finish`     | a pass ends. The body names the copies that failed and the reasons. | INFO when it is `succeeded` or `cancelled`, else by the failure type | as on the span                                   |
| `elt.pass.unrecorded` | a pass ended with no record in its sync history                     | by the failure type, ERROR when the pass itself threw                | as on the span, `exception.*`                    |
| `elt.pass.failure`    | a connection made no pass                                           | by the failure type                                                  | as on the span, `exception.*`                    |
| `elt.refresh.failure` | a derived dataset started to fail, once for each run of failures    | by the failure type                                                  | `elt.dataset`, `elt.failure_type`, `exception.*` |

A `transient` failure heals by itself, so its record is a WARN. A `config` or a `system` failure is an ERROR.
