import type { ParquetField, ParquetType } from '@eltjs/codec-parquet';

// The type in the names of the Parquet format, such as `DECIMAL(9, 4)`. It has
// each part by which two types can conflict: two variants can differ only in
// whether a field is optional.
export function parquetTypeText(type: ParquetType): string {
  switch (type.kind) {
    case 'integer':
      return `${type.signed ? 'INT' : 'UINT'}${type.bitWidth}`;
    case 'float':
      return ({ 16: 'FLOAT16', 32: 'FLOAT', 64: 'DOUBLE' } as const)[
        type.bitWidth
      ];
    case 'decimal':
      return `DECIMAL(${type.precision}, ${type.scale})`;
    case 'time':
    case 'timestamp':
      return `${type.kind.toUpperCase()}(${type.unit}, ${type.isAdjustedToUTC ? 'UTC' : 'no zone'})`;
    case 'bytes':
      return type.physical.name === 'FIXED_LEN_BYTE_ARRAY'
        ? `${type.physical.name}(${type.physical.length})`
        : type.physical.name;
    case 'geometry':
      return `GEOMETRY(${type.crs})`;
    case 'geography':
      return `GEOGRAPHY(${type.crs}, ${type.algorithm})`;
    case 'list':
      return `LIST<${valueText(type.element)}>`;
    case 'map':
      return `MAP<${valueText(type.key)}, ${valueText(type.value)}>`;
    case 'group':
    case 'variant':
      return `${type.kind.toUpperCase()}<${type.fields.map((field) => `${JSON.stringify(field.name)}: ${valueText(field)}`).join(', ')}>`;
    case 'unknown':
      return `${parquetTypeText(type.type)} annotated as ${type.annotation}`;
    case 'boolean':
    case 'date':
    case 'int96':
    case 'interval':
    case 'string':
    case 'enum':
    case 'json':
    case 'uuid':
    case 'bson':
    case 'null':
      return type.kind.toUpperCase();
  }
}

function valueText({ nullable, type }: ParquetField): string {
  return `${nullable ? 'optional ' : ''}${parquetTypeText(type)}`;
}
