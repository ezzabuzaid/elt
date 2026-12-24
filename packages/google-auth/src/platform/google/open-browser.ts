import { Command, ExitError } from '@zukhruf/process';

// Other environments provide their own googleSession openBrowser callback.
export async function openBrowser(url: string): Promise<void> {
  const target = new URL(url);
  if (target.protocol !== 'https:')
    throw new TypeError('Only an https consent link is opened');
  if (process.platform !== 'darwin')
    throw new Error(
      'Provide a googleSession openBrowser callback on this platform',
    );
  const run = await new Command('/usr/bin/open', [target.href], {
    name: 'open',
    env: {},
    clock: globalThis,
  }).run();
  if (run.exitCode !== 0) throw new ExitError('open', run);
}
