import {
  Retention,
  type VanishedRecord,
  type Verdict,
} from '@zukhruf/snapshot-differential';

// Biome's sync removes its copies of another device's records before their
// maximum age and does not say whether the user deleted them there, so such a
// record expires at any age (ADR 0003). This Mac's own records follow
// Retention.
export class SyncedRetention extends Retention {
  override vanished(record: VanishedRecord): Verdict {
    return record.key.origin === 'local' ? super.vanished(record) : 'expired';
  }
}
