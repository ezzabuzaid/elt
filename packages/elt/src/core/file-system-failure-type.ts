import { isErrno, isPermissionError } from '@zukhruf/fs';

import type { FailureType } from './source.ts';

// The failure type that the code of a file-system error gives alone: config
// for a file or folder that the system keeps from this process, or that is on
// a read-only file system, since only a person changes that. undefined: the
// side decides.
export function fileSystemFailureType(error: unknown): FailureType | undefined {
  return isPermissionError(error) || isErrno(error, 'EROFS')
    ? 'config'
    : undefined;
}
