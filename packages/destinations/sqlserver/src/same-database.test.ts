import assert from 'node:assert/strict';

import { test } from '@testrig/parameterized';

import {
  SqlServerDestination,
  type SqlServerLogin,
  sameDatabase,
} from './index.ts';

const address = {
  server: 'shop.database.windows.net',
  port: 1433,
  database: 'shop',
  trustServerCertificate: false,
};

// A credential that refers to itself, as one with a client and its cache can,
// so it has no JSON text.
function credential() {
  const made = { getToken: async () => null, self: {} };
  made.self = made;
  return made;
}

const same = (one: SqlServerLogin, other: SqlServerLogin) =>
  sameDatabase(
    new SqlServerDestination({ login: one }),
    new SqlServerDestination({ login: other }),
  );

test('two logins of one address with one credential object are one database, and with two credentials are two', () => {
  const app = credential();
  const signIn = { kind: 'credential', credential: app } as const;

  assert.equal(
    same(
      { ...address, signIn },
      { signIn: { credential: app, kind: 'credential' }, ...address },
    ),
    true,
  );
  assert.equal(
    same(
      { ...address, signIn },
      { ...address, signIn: { kind: 'credential', credential: credential() } },
    ),
    false,
  );
});

test('two password logins of one address are one database when they name one user, and a password and a credential are two', () => {
  const signIn = { kind: 'password', user: 'loader', password: 'p' } as const;

  assert.equal(
    same(
      { ...address, signIn },
      {
        signIn: { password: 'p', user: 'loader', kind: 'password' },
        ...address,
      },
    ),
    true,
  );
  assert.equal(
    same(
      { ...address, signIn },
      { ...address, signIn: { ...signIn, user: 'reader' } },
    ),
    false,
  );
  assert.equal(
    same(
      { ...address, signIn },
      { ...address, signIn: { kind: 'credential', credential: credential() } },
    ),
    false,
  );
});

void test.each(
  [
    { server: 'other.database.windows.net' },
    { port: 1434 },
    { database: 'other' },
    { trustServerCertificate: true },
  ],
  (changed) =>
    test(`two logins of one credential are two databases when the address differs in its ${Object.keys(changed).join()}`, () => {
      const login: SqlServerLogin = {
        ...address,
        signIn: { kind: 'credential', credential: credential() },
      };

      assert.equal(same(login, { ...login, ...changed }), false);
    }),
);
