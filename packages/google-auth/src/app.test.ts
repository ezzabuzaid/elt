import assert from 'node:assert/strict';
import { type KeyObject, generateKeyPairSync, sign } from 'node:crypto';
import { test } from 'node:test';

import { Msw } from '@zukhruf/testing/msw';
import { OAuth2Client } from 'google-auth-library';
import { HttpResponse, http } from 'msw';

import { GoogleOAuthApp } from './app.ts';
import type { GoogleOAuthCredential } from './credential.ts';
import { GoogleGrant } from './grant.ts';
import type { GoogleRequester } from './requester.ts';
import { GOOGLE_BIGQUERY_SCOPE } from './scopes.ts';

const APP = new GoogleOAuthApp({
  clientId: 'client-id',
  clientSecret: 'client-secret',
  clock: globalThis,
});
const REVOKE_URL = 'https://oauth2.googleapis.com/revoke';
const TOKEN_URL = 'https://oauth2.googleapis.com/token';
const CERTS_URL = 'https://www.googleapis.com/oauth2/v1/certs';
const KEY_ID = 'signing-key';

const CREDENTIAL: GoogleOAuthCredential = {
  clientId: 'client-id',
  kind: 'GOOGLE_BIGQUERY_OAUTH',
  refreshToken: 'refresh-token',
  scope: 'openid email',
};

/**
 * Google's side of the code exchange, at the wire: the token endpoint answers
 * `token` with an ID token for `account`, signed by a fresh key whose public
 * half the certificates endpoint serves, so `verifyIdToken` checks a real
 * signature, audience, issuer and expiry.
 * Copy (strike 2): consent.test.ts `answerGoogle` holds the same answer with
 * a fixed account; mirror every fix in both.
 */
function answerGoogle(
  token: { readonly refresh_token?: string; readonly scope: string },
  account: { readonly email: string; readonly sub: string },
) {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  const now = Math.floor(Date.now() / 1000);
  const idToken = signedJwt(privateKey, {
    aud: 'client-id',
    email: account.email,
    exp: now + 3600,
    iat: now,
    iss: 'https://accounts.google.com',
    sub: account.sub,
  });
  const google = new Msw().intercept(
    http.post(TOKEN_URL, () =>
      HttpResponse.json({
        ...token,
        access_token: 'access-token',
        expires_in: 3599,
        id_token: idToken,
        token_type: 'Bearer',
      }),
    ),
    http.get(CERTS_URL, () =>
      HttpResponse.json({
        [KEY_ID]: publicKey.export({ format: 'pem', type: 'spki' }),
      }),
    ),
  );
  return {
    idToken,
    [Symbol.asyncDispose]: () => google[Symbol.asyncDispose](),
  };
}

function signedJwt(privateKey: KeyObject, claims: object): string {
  const part = (value: object) =>
    Buffer.from(JSON.stringify(value)).toString('base64url');
  const signed = `${part({ alg: 'RS256', kid: KEY_ID, typ: 'JWT' })}.${part(claims)}`;
  return `${signed}.${sign('sha256', Buffer.from(signed), privateKey).toString('base64url')}`;
}

test('the client over a grant satisfies the requester contract', () => {
  // The annotation is the assertion: this file stops compiling the day
  // `OAuth2Client.request` stops fitting, which is the only way a product
  // module could silently diverge from every stub it is tested with.
  const client = APP.client(new GoogleGrant(CREDENTIAL), ['openid']);
  const requester: GoogleRequester = client;

  assert.ok(client instanceof OAuth2Client);
  assert.equal(typeof requester.request, 'function');
});

test('accepts the canonical Google email scope', async () => {
  const redirectUri = 'http://127.0.0.1:49152/oauth/callback';
  const { flow, url } = await APP.authorize(
    redirectUri,
    [GOOGLE_BIGQUERY_SCOPE],
    { kind: 'initial' },
  );
  const state = new URL(url).searchParams.get('state') ?? '';
  assert.notEqual(state, '');

  await using google = answerGoogle(
    {
      refresh_token: 'refresh-token',
      scope: `openid https://www.googleapis.com/auth/userinfo.email ${GOOGLE_BIGQUERY_SCOPE}`,
    },
    { email: 'person@example.test', sub: 'google-account-id' },
  );
  const { grant, idToken } = await APP.complete(
    `${redirectUri}?code=authorization-code&state=${state}`,
    flow,
  );

  assert.deepEqual(grant.credential, {
    clientId: 'client-id',
    googleAccountEmail: 'person@example.test',
    googleAccountId: 'google-account-id',
    kind: 'GOOGLE_BIGQUERY_OAUTH',
    refreshToken: 'refresh-token',
    scope: `openid https://www.googleapis.com/auth/userinfo.email ${GOOGLE_BIGQUERY_SCOPE}`,
  });
  assert.equal(idToken, google.idToken);
  assert.deepEqual(grant.account, {
    email: 'person@example.test',
    id: 'google-account-id',
  });
});

test('the consent URL asks for identity plus the data scopes, once each', async () => {
  const { url } = await APP.authorize(
    'http://127.0.0.1:49152/oauth/callback',
    [GOOGLE_BIGQUERY_SCOPE, GOOGLE_BIGQUERY_SCOPE],
    { kind: 'select' },
  );
  const params = new URL(url).searchParams;

  assert.equal(
    params.get('scope'),
    `openid email profile ${GOOGLE_BIGQUERY_SCOPE}`,
  );
  assert.equal(params.get('prompt'), 'consent select_account');
  assert.equal(params.get('access_type'), 'offline');
  assert.equal(params.get('code_challenge_method'), 'S256');
});

test('a grant without a refresh token is refused', async () => {
  const redirectUri = 'http://127.0.0.1:49152/oauth/callback';
  const { flow, url } = await APP.authorize(
    redirectUri,
    [GOOGLE_BIGQUERY_SCOPE],
    { kind: 'initial' },
  );
  const state = new URL(url).searchParams.get('state');
  await using _google = answerGoogle(
    { scope: 'openid email' },
    { email: 'person@example.test', sub: 'google-account-id' },
  );

  await assert.rejects(
    APP.complete(
      `${redirectUri}?code=authorization-code&state=${String(state)}`,
      flow,
    ),
    /durable authorization/,
  );
});

test('revoke hands the refresh token to Google', async () => {
  const revoked: (string | null)[] = [];
  const server = new Msw().intercept(
    http.post(REVOKE_URL, ({ request }) => {
      revoked.push(new URL(request.url).searchParams.get('token'));
      return HttpResponse.json({});
    }),
  );
  try {
    await APP.revoke(new GoogleGrant(CREDENTIAL));

    assert.deepEqual(revoked, ['refresh-token']);
  } finally {
    await server.cleanup();
  }
});
