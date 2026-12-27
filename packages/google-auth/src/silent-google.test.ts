import assert from 'node:assert/strict';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { type Socket, createServer } from 'node:net';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { buffer } from 'node:stream/consumers';
import { test } from 'node:test';
import { setImmediate as turn } from 'node:timers/promises';

import type { Clock } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TestClock } from '@zukhruf/testing/clock';
import type { OAuth2Client } from 'google-auth-library';

import {
  GOOGLE_DRIVE_READONLY_SCOPE,
  GoogleGrant,
  GoogleOAuthApp,
  GoogleUnreachableError,
  download,
  googleFailureType,
  googleRetry,
} from './index.ts';

const JSON_HEAD =
  'HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 500\r\n\r\n';
const TOKEN = JSON.stringify({
  access_token: 'access-token',
  expires_in: 3599,
});

const answer = (status: string, body: string) =>
  `HTTP/1.1 ${status}\r\ncontent-type: application/json\r\ncontent-length: ${body.length}\r\nconnection: close\r\n\r\n${body}`;

/**
 * Google at the end of a real TCP connection. `reply` gets each connection
 * with the first line of its request, or without one for `accept`, where the
 * server never reads. What `reply` does not write never comes: the connection
 * stays open and silent.
 */
async function google(
  reply: (socket: Socket, line: string) => void,
  { reads = true }: { readonly reads?: boolean } = {},
) {
  const sockets: Socket[] = [];
  const server = createServer((socket) => {
    sockets.push(socket);
    // The client ends a request that it gives up by a reset.
    socket.on('error', () => {
      socket.destroy();
    });
    if (reads)
      socket.once('data', (bytes) =>
        reply(socket, String(bytes).split('\r\n')[0] ?? ''),
      );
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert.ok(address instanceof Object);
  return {
    /** Resolves when connection `count` is here. */
    async connected(count: number) {
      while (sockets.length < count) await turn();
    },
    origin: `http://127.0.0.1:${address.port}`,
    sockets,
    async [Symbol.asyncDispose]() {
      for (const socket of sockets) socket.destroy();
      server.close();
      await once(server, 'close');
    },
  };
}

// The client of a real grant, with no access token yet, whose token endpoint is
// at `origin`.
function client(origin: string, clock: Clock): OAuth2Client {
  const oauth = new GoogleOAuthApp({
    clientId: 'client-id',
    clientSecret: 'client-secret',
    clock,
  }).client(
    new GoogleGrant({
      clientId: 'client-id',
      kind: 'GOOGLE_BIGQUERY_OAUTH',
      refreshToken: 'refresh-token',
      scope: GOOGLE_DRIVE_READONLY_SCOPE,
    }),
    [GOOGLE_DRIVE_READONLY_SCOPE],
  );
  Object.assign(oauth.endpoints, { oauth2TokenUrl: `${origin}/token` });
  return oauth;
}

function signedIn(origin: string, clock: Clock): OAuth2Client {
  const oauth = client(origin, clock);
  oauth.setCredentials({
    access_token: 'access-token',
    expiry_date: Date.now() + 3_600_000,
  });
  return oauth;
}

const PENDING = 'it still waits';

const settled = (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => 'it succeeded',
    (error: unknown) => error,
  );

// What `outcome` is after some real turns of the loop, in which the sockets
// work and no time passes on the clock of the test.
async function soon(outcome: Promise<unknown>): Promise<unknown> {
  for (let turns = 0; turns < 50; turns += 1) await turn();
  return Promise.race([outcome, turn(PENDING)]);
}

// Moves the clock, and proves that the time ended nothing.
async function waitsFor(
  ms: number,
  clock: TestClock,
  outcome: Promise<unknown>,
) {
  assert.equal(await soon(outcome), PENDING);
  await clock.tick(ms);
  assert.equal(await soon(outcome), PENDING);
}

// Moves the clock over one whole limit, and proves that nothing ended before.
async function spendLimit(clock: TestClock, outcome: Promise<unknown>) {
  await waitsFor(119_999, clock, outcome);
  await clock.tick(1);
}

function assertTimedOut(error: unknown, attempts: number) {
  assert.ok(error instanceof GoogleUnreachableError, String(error));
  assert.match(error.message, /^127\.0\.0\.1:\d+ did not answer: ETIMEDOUT$/);
  assert.equal(error.attempts, attempts);
  assert.equal(googleFailureType(error), 'transient');
}

// The ways in which a server that has the connection can say nothing.
const silentServers = () =>
  Promise.all([
    // It reads nothing.
    google(() => {}, { reads: false }),
    // It reads the request and answers nothing.
    google(() => {}),
    // It sends half of its answer.
    google((socket) => {
      socket.write(`${JSON_HEAD}{"access_token":`);
    }),
  ]);

test('a token request gives up after three tries of 120 s when Google reads nothing, answers nothing or sends half of its answer', async (t) => {
  await Promise.all(
    (await silentServers()).map(async (server) => {
      await using silent = server;
      await using clock = new TestClock(t, 0);

      const outcome = settled(client(silent.origin, clock).getAccessToken());
      for (const count of [1, 2, 3]) {
        await silent.connected(count);
        await spendLimit(clock, outcome);
      }

      assertTimedOut(await outcome, 3);
    }),
  );
});

test('an API request gives up after 120 s when Google reads nothing, answers nothing or sends half of its answer', async (t) => {
  await Promise.all(
    (await silentServers()).map(async (server) => {
      await using silent = server;
      await using clock = new TestClock(t, 0);

      const outcome = settled(
        signedIn(silent.origin, clock).request({
          url: `${silent.origin}/files`,
          ...googleRetry({ clock: globalThis }),
        }),
      );
      await silent.connected(1);
      await spendLimit(clock, outcome);

      assertTimedOut(await outcome, 1);
    }),
  );
});

test('a token that expired between two requests is refreshed under the same limit', async (t) => {
  await using clock = new TestClock(t, 0);
  await using silent = await google((socket, line) => {
    if (line.startsWith('GET /files')) socket.write(answer('200 OK', '{}'));
  });
  const oauth = signedIn(silent.origin, clock);
  const url = `${silent.origin}/files`;
  await oauth.request({ url });
  oauth.setCredentials({ ...oauth.credentials, expiry_date: Date.now() - 1 });

  const outcome = settled(oauth.request({ url }));
  for (const count of [2, 3, 4]) {
    await silent.connected(count);
    await spendLimit(clock, outcome);
  }

  assertTimedOut(await outcome, 3);
});

test('a token request that Google refuses late gives each of its four tries 120 s of its own', async (t) => {
  await using clock = new TestClock(t, 0);
  await using failing = await google(() => {});

  const outcome = settled(client(failing.origin, clock).getAccessToken());
  for (const count of [1, 2, 3]) {
    await failing.connected(count);
    await waitsFor(100_000, clock, outcome);
    failing.sockets[count - 1]?.write(answer('503 Service Unavailable', '{}'));
  }
  await failing.connected(4);
  await spendLimit(clock, outcome);

  assertTimedOut(await outcome, 4);
});

test('a refusal of a download whose text stops halfway gives up after 120 s', async (t) => {
  await using clock = new TestClock(t, 0);
  await using silent = await google((socket) => {
    socket.write(`${JSON_HEAD.replace('200 OK', '403 Forbidden')}{"error":`);
  });
  await using scratch = await new TemporaryFiles().directory('silent-');

  const outcome = settled(
    download(
      signedIn(silent.origin, clock),
      { url: `${silent.origin}/file` },
      join(scratch.path, 'file.bin'),
    ),
  );
  await silent.connected(1);
  await spendLimit(clock, outcome);

  assertTimedOut(await outcome, 1);
});

test('a download gives up 120 s after the last bytes of Google, however long it ran before them', async (t) => {
  await using clock = new TestClock(t, 0);
  await using slow = await google((socket) => {
    socket.write(
      'HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\ncontent-length: 500\r\n\r\n',
    );
  });
  await using scratch = await new TemporaryFiles().directory('silent-');
  const path = join(scratch.path, 'file.bin');

  const outcome = settled(
    download(
      signedIn(slow.origin, clock),
      { url: `${slow.origin}/file` },
      path,
    ),
  );
  // 400 s in all, and never 120 s without a byte.
  for (const bytes of ['x', 'xx', 'xxx', 'xxxx']) {
    await waitsFor(100_000, clock, outcome);
    slow.sockets[0]?.write('x');
    while (!existsSync(path) || (await readFile(path, 'utf8')) !== bytes)
      await turn();
  }
  await spendLimit(clock, outcome);

  assertTimedOut(await outcome, 1);
});

test('a reader that stops for longer than 120 s still gets the whole body', async (t) => {
  await using clock = new TestClock(t, 0);
  // More than the buffers between the socket and the reader hold.
  const size = 8 * 2 ** 20;
  await using served = await google((socket) => {
    socket.write(
      `HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\ncontent-length: ${size}\r\n\r\n`,
    );
    socket.write(Buffer.alloc(size));
  });
  const { data } = await signedIn(served.origin, clock).request({
    responseType: 'stream',
    url: `${served.origin}/file`,
  });
  assert.ok(data instanceof Readable);
  await once(data, 'readable');

  await clock.tick(600_000);

  assert.equal((await buffer(data)).length, size);
});

test('a stop ends one caller at once while the token request is silent, and the other caller of the session gets its answer', async () => {
  const tokenRequests: Socket[] = [];
  await using silent = await google((socket, line) => {
    if (line.startsWith('POST /token')) tokenRequests.push(socket);
    else socket.write(answer('200 OK', '{"files":[]}'));
  });
  const session = client(silent.origin, globalThis);
  const stop = new AbortController();
  const stopped = new Error('the pass was stopped');
  const url = `${silent.origin}/files`;

  const first = settled(session.request({ signal: stop.signal, url }));
  const second = session.request({ url });
  while (tokenRequests.length < 2) await turn();
  stop.abort(stopped);
  const firstOutcome = await first;
  for (const socket of tokenRequests) socket.write(answer('200 OK', TOKEN));

  assert.equal(firstOutcome, stopped);
  assert.deepEqual((await second).data, { files: [] });
});

test('a stop ends a download whose body went silent', async () => {
  const stop = new AbortController();
  const stopped = new Error('the pass was stopped');
  await using silent = await google((socket) => {
    socket.write(`${JSON_HEAD}half`);
  });
  await using scratch = await new TemporaryFiles().directory('silent-');
  const path = join(scratch.path, 'file.bin');

  const outcome = settled(
    download(
      signedIn(silent.origin, globalThis),
      { signal: stop.signal, url: `${silent.origin}/file` },
      path,
    ),
  );
  while (!existsSync(path) || (await readFile(path, 'utf8')) !== 'half')
    await turn();
  stop.abort(stopped);

  assert.equal(await outcome, stopped);
});

test('a stop ends the second try of a request, and closes its connection', async () => {
  const stop = new AbortController();
  const stopped = new Error('the pass was stopped');
  await using silent = await google(() => {});

  const outcome = settled(
    signedIn(silent.origin, globalThis).request({
      url: `${silent.origin}/files`,
      ...googleRetry({ clock: globalThis, signal: stop.signal }),
    }),
  );
  await silent.connected(1);
  await soon(outcome);
  silent.sockets[0]?.write(answer('503 Service Unavailable', '{}'));
  await silent.connected(2);
  const [, second] = silent.sockets;
  assert.ok(second);
  stop.abort(stopped);

  assert.equal(await outcome, stopped);
  // The request itself ends too, not only the wait for it.
  if (!second.destroyed) await once(second, 'close');
});

test('a request that was stopped before it starts sends nothing', async () => {
  await using silent = await google(() => {});
  const stopped = new Error('the pass was stopped');

  const outcome = settled(
    client(silent.origin, globalThis).request({
      signal: AbortSignal.abort(stopped),
      url: `${silent.origin}/files`,
    }),
  );

  assert.equal(await outcome, stopped);
  await soon(outcome);
  assert.equal(silent.sockets.length, 0);
});
