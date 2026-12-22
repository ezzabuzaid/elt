import type { FieldRepetitionType, SchemaElement } from 'hyparquet';

import { ParquetValue } from './parquet-value.ts';

// A value in one column of the file.
export abstract class ScalarValue extends ParquetValue {
  // The physical type, and the annotation that says what it means.
  protected abstract readonly type: Omit<
    SchemaElement,
    'name' | 'repetition_type'
  >;

  override elements(
    name: string,
    repetition: FieldRepetitionType,
  ): readonly SchemaElement[] {
    return [{ ...this.type, name, repetition_type: repetition }];
  }
}
