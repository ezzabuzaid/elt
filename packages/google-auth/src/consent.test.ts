import assert from 'node:assert/strict';
import { type KeyObject, generateKeyPairSync, sign } from 'node:crypto';
import { test } from 'node:test';

import { Msw } from '@zukhruf/testing/msw';
import { HttpResponse, http } from 'msw';

import { GoogleOAuthApp } from './app.ts';
import { GoogleConsent } from './consent.ts';
import type { GoogleDataGrantCredential } from './credential.ts';
import type { GoogleGrantVaultStore } from './grant-store.ts';
import { GoogleGrantVault } from './grant-vault.ts';
import { GoogleAccountGrant } from './grant.ts';
import { GOOGLE_ANALYTICS_SCOPE, GOOGLE_BIGQUERY_SCOPE } from './scopes.ts';

const APP = new GoogleOAuthApp({
  clientId: 'client-id',
  clientSecret: 'client-secret',
  clock: globalThis,
});
const REDIRECT_URI = 'http://127.0.0.1:49152/oauth/callback';
const USER = 'user-1';
const TOKEN_URL = 'https://oauth2.googleapis.com/token';
const CERTS_URL = 'https://www.googleapis.com/oauth2/v1/certs';
const KEY_ID = 'signing-key';

const STORED: GoogleDataGrantCredential = {
  clientId: 'client-id',
  googleAccountEmail: 'owner@acme.example',
  googleAccountId: 'google-1',
  kind: 'GOOGLE_BIGQUERY_OAUTH',
  refreshToken: 'refresh',
  scope: `openid email ${GOOGLE_BIGQUERY_SCOPE}`,
};

function consent(stored?: GoogleDataGrantCredential) {
  const rows = new Map<string, unknown>();
  const store: GoogleGrantVaultStore = {
    async read(ref) {
      return rows.get(ref);
    },
    async write(ref, value) {
      rows.set(ref, value);
    },
    async remove(ref) {
      rows.delete(ref);
    },
  };
  const vault = new GoogleGrantVault({ directory: 'google', store });
  const ready = stored
    ? vault.save(USER, new GoogleAccountGrant(stored))
    : Promise.resolve();
  return { consent: new GoogleConsent({ app: APP, vault }), ready, rows };
}

/**
 * Google's side of the code exchange, at the wire: the token endpoint answers
 * `scope` with an ID token for the stored account, signed by a fresh key
 * whose public half the certificates endpoint serves, so `verifyIdToken`
 * checks a real signature, audience, issuer and expiry.
 * Copy (strike 2): app.test.ts `answerGoogle` holds the same answer and takes
 * the token and the account as arguments; mirror every fix in both.
 */
function answerGoogle(scope: string): AsyncDisposable {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  const now = Math.floor(Date.now() / 1000);
  const idToken = signedJwt(privateKey, {
    aud: 'client-id',
    email: 'owner@acme.example',
    exp: now + 3600,
    iat: now,
    iss: 'https://accounts.google.com',
    sub: 'google-1',
  });
  return new Msw().intercept(
    http.post(TOKEN_URL, () =>
      HttpResponse.json({
        access_token: 'fresh',
        expires_in: 3599,
        id_token: idToken,
        refresh_token: 'refresh-2',
        scope,
        token_type: 'Bearer',
      }),
    ),
    http.get(CERTS_URL, () =>
      HttpResponse.json({
        [KEY_ID]: publicKey.export({ format: 'pem', type: 'spki' }),
      }),
    ),
  );
}

function signedJwt(privateKey: KeyObject, claims: object): string {
  const part = (value: object) =>
    Buffer.from(JSON.stringify(value)).toString('base64url');
  const signed = `${part({ alg: 'RS256', kid: KEY_ID, typ: 'JWT' })}.${part(claims)}`;
  return `${signed}.${sign('sha256', Buffer.from(signed), privateKey).toString('base64url')}`;
}

test('current answers only when the grant covers the scopes and the account is kept', async () => {
  const { consent: c, ready } = consent(STORED);
  await ready;

  const kept = await c.current(USER, [GOOGLE_BIGQUERY_SCOPE], {
    differentAccount: false,
  });
  assert.equal(kept?.grant.account.id, 'google-1');
  assert.equal(
    await c.current(USER, [GOOGLE_ANALYTICS_SCOPE], {
      differentAccount: false,
    }),
    undefined,
  );
  assert.equal(
    await c.current(USER, [GOOGLE_BIGQUERY_SCOPE], { differentAccount: true }),
    undefined,
  );
});

test('a grant issued to another OAuth client is not current, so consent runs', async () => {
  // Refreshing it would pair that client's id with this app's secret, which
  // Google refuses as invalid_client partway through a run.
  const { consent: c, ready } = consent({
    ...STORED,
    clientId: 'other-client',
  });
  await ready;

  const current = await c.current(USER, [GOOGLE_BIGQUERY_SCOPE], {
    differentAccount: false,
  });

  assert.equal(current, undefined);
});

test('begin with no grant asks for identity plus the data scopes', async () => {
  const { consent: c } = consent();

  const { ticket, url } = await c.begin(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: false,
    redirectUri: REDIRECT_URI,
  });

  const params = new URL(url).searchParams;
  assert.equal(
    params.get('scope'),
    `openid email profile ${GOOGLE_ANALYTICS_SCOPE}`,
  );
  assert.equal(params.get('prompt'), 'consent');
  assert.equal(params.get('login_hint'), null);
  assert.equal(params.get('state'), ticket.flow.state);
  assert.equal(ticket.userId, USER);
  assert.equal(ticket.flow.redirectUri, REDIRECT_URI);
});

test('begin with a grant that lacks a scope asks for the union and names the account', async () => {
  const { consent: c, ready } = consent(STORED);
  await ready;

  const { url } = await c.begin(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: false,
    redirectUri: REDIRECT_URI,
  });

  const params = new URL(url).searchParams;
  assert.equal(
    params.get('scope'),
    `openid email profile ${GOOGLE_BIGQUERY_SCOPE} ${GOOGLE_ANALYTICS_SCOPE}`,
  );
  assert.equal(params.get('login_hint'), 'google-1');
  assert.equal(params.get('prompt'), 'consent');
});

test('begin for a different account starts from the data scopes and lets the user pick', async () => {
  const { consent: c, ready } = consent(STORED);
  await ready;

  const { url } = await c.begin(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: true,
    redirectUri: REDIRECT_URI,
  });

  const params = new URL(url).searchParams;
  assert.equal(
    params.get('scope'),
    `openid email profile ${GOOGLE_ANALYTICS_SCOPE}`,
  );
  assert.equal(params.get('prompt'), 'consent select_account');
  assert.equal(params.get('login_hint'), null);
});

test('finish saves the grant, makes it active, and the ticket survives JSON', async () => {
  const { consent: c, rows } = consent();
  const { ticket, url } = await c.begin(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: false,
    redirectUri: REDIRECT_URI,
  });
  await using _google = answerGoogle(`openid email ${GOOGLE_ANALYTICS_SCOPE}`);
  const state = new URL(url).searchParams.get('state');

  // A host may keep the ticket as JSON until the callback, which then gets
  // another object with the same data.
  assert.deepEqual(JSON.parse(JSON.stringify(ticket)), ticket);
  const finished = await c.finish(
    structuredClone(ticket),
    `${REDIRECT_URI}?code=authorization-code&state=${String(state)}`,
  );

  assert.equal(finished.grant.account.email, 'owner@acme.example');
  assert.equal(finished.grant.credential.refreshToken, 'refresh-2');
  assert.equal(rows.get(finished.ref), finished.grant.credential);
  const current = await c.current(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: false,
  });
  assert.equal(current?.ref, finished.ref);
});

test('a refused consent rejects and writes nothing', async () => {
  const { consent: c, rows } = consent();
  const { ticket } = await c.begin(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: false,
    redirectUri: REDIRECT_URI,
  });

  await assert.rejects(
    c.finish(
      ticket,
      `${REDIRECT_URI}?error=access_denied&state=${ticket.flow.state}`,
    ),
    /Google authorization failed: access_denied/,
  );
  assert.equal(rows.size, 0);
});

test('partial data consent preserves the previous grant', async () => {
  const { consent: c, ready, rows } = consent(STORED);
  await ready;
  const before = new Map(rows);
  const { ticket } = await c.begin(USER, [GOOGLE_ANALYTICS_SCOPE], {
    differentAccount: false,
    redirectUri: REDIRECT_URI,
  });
  await using _google = answerGoogle('openid email profile');

  await assert.rejects(
    c.finish(ticket, `${REDIRECT_URI}?code=code&state=${ticket.flow.state}`),
    /every requested permission/,
  );
  assert.deepEqual(rows, before);
});
