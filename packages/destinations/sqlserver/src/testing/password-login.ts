import type { SqlServerDatabase } from '@testrig/sqlserver';

import type { SqlServerLogin } from '../index.ts';

// The login of a test database, whose server signs its own certificate.
export const passwordLogin = ({
  server,
  port,
  database,
  user,
  password,
}: SqlServerDatabase['config']): SqlServerLogin => ({
  server,
  port,
  database,
  signIn: { kind: 'password', user, password },
  trustServerCertificate: true,
});
