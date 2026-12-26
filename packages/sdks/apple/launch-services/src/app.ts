import { Command, ExitError } from '@zukhruf/process';
import { SingleFlight } from '@zukhruf/single-flight';
import { MemoryStore } from '@zukhruf/single-flight/memory';

// Callers that ask about one app while a read of it runs join that read, so a
// check that asks once for each of its streams starts one process. A caller
// that asks after the read ended starts a new one: an answer is never reused,
// so a launch or a quit shows at the next question.
const reads = new SingleFlight<boolean>(new MemoryStore());

// An app of this Mac, by its bundle identifier and the name a user knows it by.
export class App {
  readonly id: string;
  readonly name: string;

  constructor({ id, name }: { id: string; name: string }) {
    this.id = id;
    this.name = name;
  }

  // Whether macOS has the app running, as Launch Services lists it.
  async running(): Promise<boolean> {
    const { value } = await reads.run(this.id, () => read(this.id));
    return value;
  }
}

async function read(id: string): Promise<boolean> {
  const run = await new Command(
    '/usr/bin/lsappinfo',
    ['info', '-only', 'pid', '-app', id],
    { name: 'lsappinfo', env: {}, clock: globalThis },
  ).run();
  if (run.exitCode !== 0) throw new ExitError('lsappinfo', run);
  // Older macOS prints `"pid"=123`; macOS 27 prints `pid = 123`. An app that
  // is not running prints no pid.
  return /\bpid"?\s*=\s*\d+/.test(run.stdout);
}
