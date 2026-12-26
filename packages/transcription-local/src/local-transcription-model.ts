import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import type {
  TranscriptionModelV4,
  TranscriptionModelV4CallOptions,
  TranscriptionModelV4Result,
} from '@ai-sdk/provider';
import { TemporaryFiles } from '@zukhruf/fs';
import { JobFailedError, type Pool } from '@zukhruf/pool';
import { Command, ExitError } from '@zukhruf/process';
import { z } from 'zod';

import type { Transcript, TranscriptionRead } from './transcription-kind.ts';

// A model is its name and the language it is told the speech is in, if any;
// the path only says where its file is on this Mac, so a store moved to
// another Mac keeps the transcripts it made.
const configuration = z.strictObject({
  name: z.string().min(1),
  path: z.string().min(1),
  language: z.string().min(1).optional(),
});
export type LocalTranscriptionConfiguration = z.infer<typeof configuration>;

// A native model implements the same AI SDK contract as a hosted provider.
// It sends each file to the pool of its model's kind, which its host builds
// and disposes; a worker keeps the weights loaded across calls and
// transcribes one file at a time.
export class LocalTranscriptionModel implements TranscriptionModelV4 {
  readonly specificationVersion = 'v4';
  readonly provider = 'transcribe-cpp';
  readonly modelId: string;
  readonly #engines: Pool<TranscriptionRead, Transcript>;
  // The clock that times each response.
  readonly #clock: { readonly Date: { now(): number } };

  constructor(
    options: LocalTranscriptionConfiguration,
    engines: Pool<TranscriptionRead, Transcript>,
    clock: { readonly Date: { now(): number } },
  ) {
    const { name, language } = LocalTranscriptionModel.parse(options);
    this.modelId = JSON.stringify({ name, language });
    this.#engines = engines;
    this.#clock = clock;
  }

  static parse(value: unknown): LocalTranscriptionConfiguration {
    return configuration.parse(value);
  }

  async doGenerate(
    options: TranscriptionModelV4CallOptions,
  ): Promise<TranscriptionModelV4Result> {
    const signal = options.abortSignal;
    signal?.throwIfAborted();
    const timestamp = new Date(this.#clock.Date.now());
    await using temporary = await new TemporaryFiles().directory(
      'transcribe-local-',
    );
    const audio = join(temporary.path, 'input');
    const wav = join(temporary.path, 'audio.wav');
    await writeFile(
      audio,
      typeof options.audio === 'string'
        ? Buffer.from(options.audio, 'base64')
        : options.audio,
      { signal },
    );
    // macOS's own decoder reads WhatsApp's Opus and the other formats
    // AudioFormat accepts, so a Mac needs nothing installed. It writes the
    // engine's required 16 kHz, mono, 32-bit float samples through its best
    // sample rate converter; the default one cost recognized words. It runs
    // before the call borrows an engine, which then only transcribes.
    const run = await new Command(
      '/usr/bin/afconvert',
      [
        ...['-f', 'WAVE', '-d', 'LEF32@16000', '-c', '1'],
        ...['--src-complexity', 'bats', audio, wav],
      ],
      { name: 'afconvert', env: {}, clock: globalThis },
    ).run({ signal });
    if (run.exitCode !== 0) throw new ExitError('afconvert', run);
    const { text } = await this.#transcribe(wav, signal);
    // Cohere marks no timings, so the transcript has no segments.
    return {
      text,
      segments: [],
      language: undefined,
      durationInSeconds: undefined,
      warnings: [],
      response: { timestamp, modelId: this.modelId },
    };
  }

  // A caller of the AI SDK knows no pool: elt stores the message of a failure
  // as the reason and folds equal ones, and the pool's message names only the
  // job (pool ADR 0019). So the engine's own reason is the message.
  async #transcribe(
    path: string,
    signal: AbortSignal | undefined,
  ): Promise<Transcript> {
    try {
      return await this.#engines.run({ path }, { signal });
    } catch (error) {
      if (error instanceof JobFailedError)
        throw new Error(error.cause.message, { cause: error });
      throw error;
    }
  }
}
