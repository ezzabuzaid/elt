import { pbkdf2Sync } from 'node:crypto';
import { join } from 'node:path';

import { Command, ExitError } from '@zukhruf/process';

import type { ChromiumBrowser } from '@eltjs/sdk-chromium-browser';

import { SafeStorageUnavailableError } from './errors.ts';

// The AES key a browser encrypts its cookies with, derived as Chromium does
// from the Safe Storage password in the login keychain. macOS asks the user
// the first time; Always Allow keeps later reads silent. home is the user's
// home folder, which holds the login keychain.
export async function safeStorageKey(
  browser: ChromiumBrowser,
  home: string,
): Promise<Buffer> {
  const keychain = join(home, 'Library/Keychains/login.keychain-db');
  let password: string;
  try {
    const run = await new Command(
      '/usr/bin/security',
      [
        'find-generic-password',
        '-w',
        ...['-s', browser.service],
        ...['-a', browser.account],
        keychain,
      ],
      { name: 'security', env: {}, clock: globalThis },
    ).run();
    if (run.exitCode !== 0) throw new ExitError('security', run);
    password = run.stdout.replace(/\n$/, '');
  } catch (cause) {
    throw new SafeStorageUnavailableError(browser.name, browser.service, {
      cause,
    });
  }
  return pbkdf2Sync(password, 'saltysalt', 1003, 16, 'sha1');
}
