import { Command, ExitError } from '@zukhruf/process';
import { SingleFlight } from '@zukhruf/single-flight';
import { MemoryStore } from '@zukhruf/single-flight/memory';

// Callers that ask about one app while a read of it runs join that read, so a
// check that asks once for each of its streams starts one process. A caller
// that asks after the read ended starts a new one: an answer is never reused,
// so a launch or a quit shows at the next question.
const reads = new SingleFlight<boolean>(new MemoryStore());

// Whether macOS has an app with this bundle identifier running, as Launch
// Services lists it.
export async function appRunning(bundle: string): Promise<boolean> {
  const { value } = await reads.run(bundle, () => read(bundle));
  return value;
}

async function read(bundle: string): Promise<boolean> {
  const run = await new Command(
    '/usr/bin/lsappinfo',
    ['info', '-only', 'pid', '-app', bundle],
    { name: 'lsappinfo', env: {}, clock: globalThis },
  ).run();
  if (run.exitCode !== 0) throw new ExitError('lsappinfo', run);
  // Older macOS prints `"pid"=123`; macOS 27 prints `pid = 123`. An app that
  // is not running prints no pid.
  return /\bpid"?\s*=\s*\d+/.test(run.stdout);
}
