import { type Clock, Future } from '@zukhruf/async';
import { type Worker, WorkerUnavailableError } from '@zukhruf/pool';
import {
  Command,
  Coprocess,
  type End,
  ProcessEndedError,
  StartError,
} from '@zukhruf/process';
import { z } from 'zod';

import type { VisionRead, VisionText } from './vision-kind.ts';

const response = z.union([
  z.object({ text: z.string().nullable() }),
  z.object({ error: z.string() }),
]);

// The helper's exit code when Vision refuses it a place: EX_TEMPFAIL of
// sysexits.h.
const refused = 75;

// A helper that ends refused is a worker the pool can replace, not a failure.
function refusalToUnavailable(error: unknown): unknown {
  if (error instanceof ProcessEndedError && error.end.exitCode === refused)
    return new WorkerUnavailableError(error.message, { cause: error });
  return error;
}

// One native Vision process, which keeps its models loaded and answers each
// request with one line. Vision compiles its models once per helper binary and
// caches them, so a host pools these workers with LeaderFirst: the first fills
// that cache and the others read it.
export class VisionWorker implements Worker<VisionRead, VisionText> {
  // The memory a host sizes its pool by: a worker's own and the allocations
  // Vision makes for it outside the process, with headroom for the imports.
  static readonly memory = 2 * 1024 ** 3;
  // The deadlines of the warm-up and of each read run on it.
  readonly #clock: Clock;
  readonly #helper: Future<Coprocess>;

  // env is the whole environment of the helper.
  constructor(
    helper: string,
    { env, clock }: { env: NodeJS.ProcessEnv; clock: Clock },
  ) {
    this.#clock = clock;
    const command = new Command(helper, [], {
      name: 'Vision worker',
      env,
      clock,
    });
    this.#helper = Future.run(async () => new Coprocess(await command.start()));
  }

  // The helper says it is ready once its models are compiled. The pool asks
  // once, before it lends the worker, and waits without a time limit. A cold
  // compile took up to about 195 s, and Vision on macOS 27 can hang in its ANE
  // compile (semaphore_wait in VNCRImageReaderDetector, #3067), so a warm-up
  // that runs 10 minutes is killed: the read that waits for it fails, and the
  // next read starts a new worker. A helper that found Vision full cannot
  // serve now, so the pool waits and tries again on a new worker (pool ADR
  // 0029).
  async ready(): Promise<void> {
    const deadline = this.#clock.setTimeout(() => this.kill(), 600_000);
    try {
      const helper = await this.#helper.wait();
      z.object({ ready: z.literal(true) }).parse(await helper.receive());
    } catch (error) {
      throw refusalToUnavailable(error);
    } finally {
      this.#clock.clearTimeout(deadline);
    }
  }

  // A pool lends only a ready worker, so the deadline times recognition, not
  // model compilation, which can take longer. A helper that lost its place in
  // Vision ends as a refused warm-up does, and the pool waits and runs the
  // read again on a new worker (#8226).
  async run({ path }: VisionRead): Promise<VisionText> {
    const deadline = this.#clock.setTimeout(() => this.kill(), 120_000);
    try {
      const helper = await this.#helper.wait();
      const result = response.parse(await helper.request({ path }));
      if ('error' in result) throw new Error(result.error);
      return { text: result.text };
    } catch (error) {
      throw refusalToUnavailable(error);
    } finally {
      this.#clock.clearTimeout(deadline);
    }
  }

  // The end of the helper, or the StartError of a helper that did not start.
  async exited(): Promise<End | StartError> {
    try {
      return await (
        await this.#helper.wait()
      ).process.exited;
    } catch (error) {
      if (error instanceof StartError) return error;
      throw error;
    }
  }

  // SIGTERM, and SIGKILL when the helper is still there after the grace. A
  // helper that did not start has nothing to stop: ready() and run() reject
  // with its StartError.
  kill(): void {
    void this.#helper.wait().then(
      (helper) => helper.process.stop(),
      (error: unknown) => {
        if (!(error instanceof StartError)) throw error;
      },
    );
  }

  // Ends stdin, which asks the helper to finish, and waits for its end.
  async close(): Promise<void> {
    await (await this.#helper.wait()).close();
  }
}
