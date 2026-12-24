import { timeout } from '@zukhruf/async';
import { Command, ExitError } from '@zukhruf/process';

// The most that one script may print, and the time it may take.
const largest = 64 * 1024 * 1024;
const longest = 120_000;

export class OSA {
  // A script that throws fails with the error that osascript gives for it,
  // such as "Cannot read PDF (-2700)", and keeps the ExitError, with the end
  // of its stderr, as the cause: a reader of the failure needs the reason, not
  // the paths before it. A script that runs longer than it may is stopped, and
  // fails with a TimeoutError.
  async execute(script: string): Promise<string> {
    using limit = timeout(longest, { clock: globalThis });
    const command = new Command(
      '/usr/bin/osascript',
      ['-l', 'JavaScript', '-e', script],
      { name: 'osascript', env: {}, clock: globalThis },
    );
    await using osascript = await command.start({
      stdin: 'ignore',
      stdout: 'stream',
      signal: limit.signal,
    });
    // ponytail: buffers one batch up to 64 MiB; use chunked extraction for larger collections.
    const printed: AsyncIterable<Uint8Array> = osascript.stdout;
    const chunks: Uint8Array[] = [];
    let size = 0;
    for await (const chunk of printed) {
      size += chunk.length;
      if (size > largest)
        throw new RangeError(
          `The script printed more than the ${largest} bytes it may.`,
        );
      chunks.push(chunk);
    }
    const end = await osascript.ended;
    if (end.exitCode !== 0) {
      limit.signal.throwIfAborted();
      const failure = new ExitError(osascript.name, {
        ...end,
        stderr: osascript.stderrTail(),
      });
      const reason = executionError(failure.stderr);
      throw reason === undefined
        ? failure
        : new Error(reason, { cause: failure });
    }
    return Buffer.concat(chunks).toString('utf8');
  }
}

// The line of osascript's stderr that tells why a script failed, without
// the "Error: " that JavaScript puts before the message of each Error, or
// undefined when osascript gave none.
function executionError(stderr: string): string | undefined {
  return /execution error: (?:Error: )*(.+)$/m.exec(stderr)?.[1]?.trim();
}

export default new OSA();
