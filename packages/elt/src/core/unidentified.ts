// The answer of a rule that cannot identify an input now, such as a file on an
// unplugged disk whose format its first bytes name. It says nothing of whether
// the stored output of the input is still right, so a refresh keeps that output
// while the rule itself did not change. identity names the row that the refresh
// makes when no output can stay (ADR 0053).
export class UnidentifiedInput {
  readonly identity: string;

  constructor({ identity }: { readonly identity: string }) {
    this.identity = identity;
  }
}
