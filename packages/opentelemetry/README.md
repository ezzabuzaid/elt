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

| Span       | From → to                        | Attributes                                                                                                                                             |
| ---------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `elt.pass` | `PassStarted` → `PassFinished`   | `elt.connection`. An error when a copy did not load completely.                                                                                        |
| `elt.pass` | `PassStarted` → `PassUnrecorded` | `elt.connection`, and `elt.failure_type` unless the pass itself threw. An error with the reason: the sync history has no record of how the pass ended. |
| `elt.pass` | `PassFailed`, no length          | `elt.connection`, `elt.failure_type`. An error with the reason.                                                                                        |

## Metrics

| Instrument                   | Kind    | Attributes                     |
| ---------------------------- | ------- | ------------------------------ |
| `elt.copy.records.committed` | counter | `elt.connection`, `elt.stream` |

## Log records

Each record is in the trace of its span, so a backend links the record and the span.

| Severity | When                                            | Attributes                                                                       |
| -------- | ----------------------------------------------- | -------------------------------------------------------------------------------- |
| INFO     | a pass starts and ends                          | as on the span                                                                   |
| ERROR    | a connection made no pass                       | `elt.connection`, `elt.failure_type`, `exception.*`                              |
| ERROR    | a pass ended with no record in its sync history | `elt.connection`, `elt.failure_type` unless the pass itself threw, `exception.*` |
