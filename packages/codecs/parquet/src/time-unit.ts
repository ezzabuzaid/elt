// hyparquet exports no other way to see the unit: it refuses the whole footer
// with an error that only its message tells apart.
import { deserializeTCompactProtocol } from 'hyparquet/src/thrift.js';

// TimeType and TimestampType of the format, whose second field is the unit.
interface TimeAnnotation {
  readonly field_2?: object;
}

// The part of FileMetaData that holds the units: the schema, and the logical
// type of each element. Each field is under its id in
// https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
interface Metadata {
  readonly field_2?: readonly {
    readonly field_10?: {
      readonly field_7?: TimeAnnotation;
      readonly field_8?: TimeAnnotation;
    };
  }[];
}

// Whether a footer has a time or a timestamp in a unit that a newer version of
// the format added.
export function hasNewTimeUnit(footer: Uint8Array): boolean {
  const { field_2: schema = [] }: Metadata = deserializeTCompactProtocol({
    view: new DataView(footer.buffer, footer.byteOffset, footer.byteLength),
    offset: 0,
  });
  return schema.some(({ field_10: logical }) =>
    [logical?.field_7, logical?.field_8].some((time) =>
      Object.entries(time?.field_2 ?? {}).some(isNewUnit),
    ),
  );
}

// The union TimeUnit has the structs MILLIS, MICROS and NANOS, under the ids 1
// to 3. Any other value in it is damage: a string or a list has its indexes for
// keys.
function isNewUnit([field, unit]: [string, unknown]): boolean {
  const id = Number(/^field_(\d+)$/.exec(field)?.[1]);
  return (
    id > 3 &&
    typeof unit === 'object' &&
    !Array.isArray(unit) &&
    !(unit instanceof Uint8Array)
  );
}
