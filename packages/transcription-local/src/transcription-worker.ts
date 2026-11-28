import { resolve } from 'node:path';

import { Future } from '@zukhruf/async';
import type { Worker } from '@zukhruf/pool';
import {
  Command,
  Coprocess,
  ExitError,
  type ProcessEndedError,
  StartError,
} from '@zukhruf/process';
import { z } from 'zod';

import type { LocalTranscriptionConfiguration } from './local-transcription-model.ts';
import type { Transcript, TranscriptionRead } from './transcription-kind.ts';

const transcript = z.union([
  z.object({ text: z.string() }),
  z.object({ error: z.string() }),
]);

// One native engine process, which loads the model's weights when it starts.
// JSON Lines over stdio keeps the engine independent of Node and avoids
// opening a server port. Each request receives exactly one response.
export class TranscriptionWorker implements Worker<
  TranscriptionRead,
  Transcript
> {
  readonly #engine: Future<Coprocess>;

  constructor(
    helper: string,
    { path, language }: LocalTranscriptionConfiguration,
    // env is the whole environment of the engine.
    { env }: { env: NodeJS.ProcessEnv },
  ) {
    const command = new Command(
      helper,
      [
        '--model',
        resolve(path),
        ...(language === undefined ? [] : ['--language', language]),
      ],
      { name: 'Local transcription', env, clock: globalThis },
    );
    this.#engine = Future.run(async () => new Coprocess(await command.start()));
  }

  // Checks that the engine runs on this Mac before a host saves an enabled
  // model, without loading any weights.
  static async check(
    helper: string,
    { env }: { env: NodeJS.ProcessEnv },
  ): Promise<void> {
    const run = await new Command(helper, ['--help'], {
      name: 'Local transcription',
      env,
      clock: globalThis,
    }).run();
    if (run.exitCode !== 0) throw new ExitError('Local transcription', run);
  }

  async run({ path }: TranscriptionRead): Promise<Transcript> {
    const engine = await this.#engine.wait();
    const result = transcript.parse(await engine.request({ path }));
    if ('error' in result) throw new Error(result.error);
    return { text: result.text };
  }

  // The end of the engine, or the StartError of an engine that did not start.
  async exited(): Promise<ProcessEndedError | StartError> {
    try {
      return await (await this.#engine.wait()).exited();
    } catch (error) {
      if (error instanceof StartError) return error;
      throw error;
    }
  }

  // SIGTERM, and SIGKILL when the engine is still there after the grace. An
  // engine that did not start has nothing to stop: run() rejects with its
  // StartError.
  kill(): void {
    void this.#engine.wait().then(
      (engine) => engine.process.stop(),
      (error: unknown) => {
        if (!(error instanceof StartError)) throw error;
      },
    );
  }

  // Ends stdin, which asks the engine to finish, and waits for its end.
  async close(): Promise<void> {
    await (await this.#engine.wait()).close();
  }
}
