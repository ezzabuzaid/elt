import type { Availability } from './listing.ts';

// The files of a system that keeps no placeholders, so none is away.
export class LocalFiles implements Availability {
  async away(): Promise<ReadonlySet<string>> {
    return new Set();
  }
}
