#!/usr/bin/env node
// .husky/pre-push is a link to this file. When npm has a newer @zukhruf
// release, NewestRelease commits the bump of every pin and lockfile and stops
// the push once, so the next push sends it (zukhruf git-hooks ADR 0007).
import { MergeUpstream, NewestRelease, prePush } from '@zukhruf/git-hooks';

await prePush([
  new MergeUpstream(),
  new NewestRelease({ scopes: ['@zukhruf', '@testrig'] }),
]);
