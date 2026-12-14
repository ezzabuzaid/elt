import { PackageFormat } from './package-format.ts';

// A Wallet pass: its pass.json, which holds the pass's fields, and its
// images, which an ImageFormat reads. The manifest, a hash of each file, and
// the signature are left out.
export class WalletPassFormat extends PackageFormat {
  readonly identity = 'wallet-pass-v1';
  protected override readonly extensions = ['pkpass'];
  protected override readonly content = ['pass.json', '**/*.png'];
}
