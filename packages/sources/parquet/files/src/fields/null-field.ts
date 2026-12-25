import { Field } from './field.ts';

// A column that no file gives a type: each of its values is null.
export class NullField extends Field {
  readonly meaning = 'always null, since no file gives it a type';

  schema() {
    return { type: ['string', 'null'] } as const;
  }

  protected typedReader() {
    return undefined;
  }
}
