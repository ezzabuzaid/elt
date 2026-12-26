# @eltjs/transcription-local

A local transcription model for the AI SDK. `LocalTranscriptionModel` implements `TranscriptionModelV4` over a native worker that runs [transcribe.cpp](https://github.com/handy-computer/transcribe.cpp). The worker loads a GGUF model and runs it on Metal. Give the model to `AudioFormat` of [source-apple-macos](../sources/apple/macos/README.md#parsing), or call it directly.

```ts
import { readFile } from 'node:fs/promises';

import {
  Fixed,
  NoEviction,
  Parallel,
  Pool,
  PoolWorkers,
  computerStore,
} from '@zukhruf/pool';
import { transcribe } from 'ai';

import { LocalTranscriptionModel } from '@eltjs/transcription-local';
import { transcriptionKind } from '@eltjs/transcription-local/transcription-kind';
import { TranscriptionWorker } from '@eltjs/transcription-local/transcription-worker';

const configuration = {
  name: 'cohere-transcribe-arabic-07-2026',
  path: '/path/to/cohere-transcribe-arabic-07-2026-Q8_0.gguf',
  language: 'ar',
};
const kind = transcriptionKind(configuration);
const store = computerStore(process.env);
await using _workers = new PoolWorkers({
  kind,
  store,
  clock: globalThis,
  size: new Fixed(1),
  startup: new Parallel(),
  eviction: new NoEviction(),
  create: () =>
    new TranscriptionWorker('/path/to/transcribe-local', configuration, {
      env: process.env,
    }),
});
await using engines = new Pool({ kind, store, clock: globalThis });
const { text } = await transcribe({
  model: new LocalTranscriptionModel(configuration, engines, globalThis),
  audio: await readFile('/path/to/voice-message.opus'),
});
```

## How it transcribes

- The model converts the input with `afconvert` of macOS to 16 kHz mono 32-bit float samples. Thus a Mac needs nothing installed. It reads the audio track of a movie (MP4, MOV, M4V) directly. Input without an audio track, such as a movie with only video, fails the call; `AudioFormat` does not send such a movie.
- It then sends the file to the pool of its model's kind. An engine keeps the weights loaded across calls, and transcribes one file at a time. Each model is a kind of its own, `transcriptionKind(configuration)`, so the programs on the Mac that chose the same model share its engine. The host builds the pool and its workers, and disposes them.
- `TranscriptionWorker.check(helper, { env })` checks that the engine runs on this Mac, and loads no weights.
- Cohere decodes at most 512 tokens in one run. Thus audio longer than 40 s is cut at pauses that Silero VAD finds, into pieces of about 30 s, and the engine decodes each piece by itself. The Silero model is part of the worker.
- The transcript has no segments, because Cohere marks no timings.
- A cancel stops the decode or the inference.
- When the engine fails, `doGenerate` rejects with an `Error` whose message is the engine's reason, such as a model file that is not there. Its `cause` is the `JobFailedError` of `@zukhruf/pool`, which names the job.
- `language`, when you give it, tells the model the language of the speech. The model id holds it, so a new language reads the audio again.
- The model id is the name and the language. The path only tells where the file is on this Mac, so a store that moves to a different Mac keeps its transcripts.

To find the models that are installed on the Mac, use [sdk-macos-speech-models](../sdks/macos/speech-models/README.md).

## Development

```sh
npx nx run transcription-local:test     # builds the native worker and the package, then runs the tests
npx nx run transcription-local:helper   # builds dist/transcribe-local from native/
```
