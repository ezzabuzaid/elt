import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

import { createClock } from '@sinonjs/fake-timers';
import { test } from '@zukhruf/parameterized-test';
import { Msw } from '@zukhruf/testing/msw';
import { http } from 'msw';

import {
  GoogleGrant,
  GoogleOAuthApp,
  GoogleRefusalError,
} from '@eltjs/google-auth';

import { SearchConsoleApi, SearchConsoleQuotaError } from './index.ts';

// A real OAuth client over a stored grant: its first call mints an access
// token at the token endpoint the test's server answers.
function signedIn(clientId: string) {
  return new GoogleOAuthApp({
    clientId,
    clientSecret: 'client-secret',
    clock: globalThis,
  }).client(
    new GoogleGrant({
      kind: 'GOOGLE_BIGQUERY_OAUTH',
      clientId,
      refreshToken: 'refresh-token',
      scope: 'https://www.googleapis.com/auth/webmasters.readonly',
    }),
    ['https://www.googleapis.com/auth/webmasters.readonly'],
  );
}

/**
 * Google's side of the wire for one test, stubbed below fetch with msw. Each
 * Search Console call is answered with what `reply` returns, a JSON body or a
 * whole Response. Any other request fails the test.
 *
 * The tests of a file run at the same time (the @zukhruf/nx test runner,
 * zukhruf ADR 0026), and every Msw interception of the process sees each
 * request, the newest first. So each world is an OAuth client of its own,
 * whose token only this world mints and whose Search Console answers only
 * that token: a request of another client passes on to its own world.
 */
function google({ reply }: { reply: () => unknown }) {
  const clientId = randomUUID();
  const authorization = `Bearer access-token-${clientId}`;
  const calls: string[] = [];
  const server = new Msw().intercept(
    http.post('https://oauth2.googleapis.com/token', async ({ request }) => {
      const form = new URLSearchParams(await request.clone().text());
      if (form.get('client_id') !== clientId) return undefined;
      return Response.json({
        access_token: `access-token-${clientId}`,
        expires_in: 3600,
      });
    }),
    http.all('https://searchconsole.googleapis.com/*', ({ request }) => {
      if (request.headers.get('authorization') !== authorization) {
        return undefined;
      }
      calls.push(new URL(request.url).pathname);
      const answer = reply();
      return answer instanceof Response ? answer : Response.json(answer);
    }),
  );
  return {
    calls,
    requester: signedIn(clientId),
    [Symbol.asyncDispose]: () => server.cleanup(),
  };
}

// An error as Google's APIs answer one.
function refusal(
  status: number,
  reason: string,
  message: string,
  headers?: HeadersInit,
) {
  return Response.json(
    {
      error: {
        code: status,
        message,
        errors: [{ message, domain: 'global', reason }],
      },
    },
    { status, headers },
  );
}

// Sent with every refusal the policy retries, so the real default policy
// retries at once instead of backing off for seconds. Live, the daily quota's
// 429 carries no Retry-After.
const RETRY_NOW = { 'retry-after': '0' };

// Live, an exhausted daily quota answers 429 rateLimitExceeded with this
// message.
const quotaExceeded = () =>
  refusal(
    429,
    'rateLimitExceeded',
    'Quota exceeded for sc-domain:example.com.',
    RETRY_NOW,
  );
const serverError = () =>
  refusal(500, 'backendError', 'Internal error encountered.', RETRY_NOW);

test('a rate limit waits for the Retry-After the server asks for', async () => {
  let served = 0;
  await using searchConsole = google({
    reply: () =>
      served++ === 0
        ? refusal(429, 'rateLimitExceeded', 'Rate Limit Exceeded', {
            'retry-after': '1',
          })
        : { siteEntry: [] },
  });
  const started = performance.now();

  assert.deepEqual(
    await new SearchConsoleApi(searchConsole.requester).sites({
      clock: globalThis,
    }),
    { siteEntry: [] },
  );
  assert.equal(searchConsole.calls.length, 2);
  assert.ok(performance.now() - started >= 950, 'waited the requested second');
});

test('a Retry-After longer than a minute fails without waiting', async () => {
  await using searchConsole = google({
    reply: () =>
      refusal(429, 'rateLimitExceeded', 'Rate Limit Exceeded', {
        'retry-after': '120',
      }),
  });

  // The clock stands still, so a wait of 120 s would never end.
  await assert.rejects(
    new SearchConsoleApi(searchConsole.requester).sites({
      clock: createClock(),
    }),
    (error: unknown) => {
      assert.ok(error instanceof SearchConsoleQuotaError);
      assert.equal(error.attempts, 1);
      return true;
    },
  );
  assert.equal(searchConsole.calls.length, 1);
});

test('rate limits that never clear end after five attempts and say so', async () => {
  await using searchConsole = google({ reply: () => quotaExceeded() });

  await assert.rejects(
    new SearchConsoleApi(searchConsole.requester).sites({ clock: globalThis }),
    (error: unknown) => {
      assert.ok(error instanceof SearchConsoleQuotaError);
      assert.equal(error.status, 429);
      assert.equal(error.attempts, 5);
      return true;
    },
  );
  assert.equal(searchConsole.calls.length, 5);
});

void test.each(['rateLimitExceeded', 'userRateLimitExceeded'], (reason) =>
  test(`a ${reason} 403 that never clears ends after five attempts as a quota error`, async () => {
    await using searchConsole = google({
      reply: () => refusal(403, reason, 'Rate Limit Exceeded', RETRY_NOW),
    });

    await assert.rejects(
      new SearchConsoleApi(searchConsole.requester).sites({
        clock: globalThis,
      }),
      (error: unknown) => {
        assert.ok(error instanceof SearchConsoleQuotaError, reason);
        assert.equal(error.status, 403);
        assert.equal(error.attempts, 5);
        return true;
      },
    );
    assert.equal(searchConsole.calls.length, 5, reason);
  }),
);

test('a rate-limit 403 is retried but a scope 403 is not', async () => {
  const replies = [
    () =>
      refusal(
        403,
        'userRateLimitExceeded',
        'User Rate Limit Exceeded',
        RETRY_NOW,
      ),
    () => ({ siteEntry: [] }),
    // The same status Google uses for a missing scope or a disabled API.
    () =>
      refusal(
        403,
        'insufficientPermissions',
        'Request had insufficient authentication scopes.',
      ),
  ];
  let served = 0;
  await using searchConsole = google({ reply: () => replies[served++]?.() });
  const api = new SearchConsoleApi(searchConsole.requester);

  assert.deepEqual(await api.sites({ clock: globalThis }), { siteEntry: [] });
  assert.equal(searchConsole.calls.length, 2);
  await assert.rejects(api.sites({ clock: globalThis }), (error: unknown) => {
    assert.ok(error instanceof GoogleRefusalError);
    assert.equal(error.status, 403);
    assert.equal(
      error.message,
      'Request had insufficient authentication scopes.',
    );
    return true;
  });
  assert.equal(searchConsole.calls.length, 3);
});

test('a server error is retried, and one that persists passes through as Google sent it', async () => {
  let failing = false;
  let served = 0;
  await using searchConsole = google({
    reply: () => {
      served += 1;
      if (failing) return serverError();
      return served === 1
        ? refusal(
            503,
            'backendError',
            'The service is currently unavailable.',
            RETRY_NOW,
          )
        : { siteEntry: [] };
    },
  });
  const api = new SearchConsoleApi(searchConsole.requester);

  assert.deepEqual(await api.sites({ clock: globalThis }), { siteEntry: [] });
  assert.equal(searchConsole.calls.length, 2);
  failing = true;
  await assert.rejects(api.sites({ clock: globalThis }), (error: unknown) => {
    assert.ok(error instanceof GoogleRefusalError);
    assert.equal(error.status, 500);
    assert.equal(error.message, 'Internal error encountered.');
    return true;
  });
  assert.equal(searchConsole.calls.length, 7);
});
