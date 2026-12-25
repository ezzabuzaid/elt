# Recipe: Read a nested column and a partition field with SQL

**Use case.** Another program writes Parquet files into one folder for each country, such as `country=JO`. Each row has a list and a map. You want to filter and count the rows with SQL, by an item of the list, by a key of the map and by the country. The country is only in the name of the folder: no file has it as a column.

**What you need.** The folder of files, a `ParquetFilesSource` to read it, and a `SQLiteDestination` to load it into. The program below makes its own files with `hyparquet-writer`, so it needs no other input. Install these packages:

```sh
npm install @eltjs/elt @eltjs/elt-sqlite @eltjs/source-parquet-files @zukhruf/async @zukhruf/fs @zukhruf/sqlite-open hyparquet-writer
```

## The steps

1. Give the source the folder that holds the `country=…` folders as its `root`, and a glob that goes into them: `**/*.parquet`.
2. Copy the stream into a table of SQLite, and run the pipeline.
3. Read a list with [`json_each`](https://www.sqlite.org/json1.html#jeach). It gives one row for each item, and the item is in `value`.
4. Read a map with `json_each` too. Each item is an object `{ key, value }`. Take its parts with `->> '$.key'` and `->> '$.value'`.
5. Use the partition key, `country`, as any other column. The source makes a [partition field](../../CONTEXT.md) of that name.

## The program

The program writes two files with two shops each, copies them into a SQLite file in a temporary folder, and runs four queries. It deletes the temporary folder when it ends.

```ts title="read-shops.ts"
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { parquetWriteFile } from 'hyparquet-writer';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { ParquetFilesSource } from '@eltjs/source-parquet-files/parquet-files-source';

await using directory = await new TemporaryFiles().directory('read-shops-');
const root = join(directory.path, 'shops');

// The files of another program: one folder for each country.
const countries = {
  JO: [
    {
      shop: 'Rainbow Books',
      payments: ['cash', 'card'],
      names: { en: 'Rainbow Books', fr: 'Librairie Arc-en-ciel' },
    },
    { shop: 'Jabal Bakery', payments: ['cash'], names: { en: 'Jabal Bakery' } },
  ],
  CH: [
    {
      shop: 'Lake Cafe',
      payments: ['card', 'invoice'],
      names: { de: 'Seecafé', fr: 'Café du Lac' },
    },
    { shop: 'Old Kiosk', payments: [], names: { de: 'Alter Kiosk' } },
  ],
};
for (const [country, shops] of Object.entries(countries)) {
  const folder = join(root, `country=${country}`);
  await mkdir(folder, { recursive: true });
  parquetWriteFile({
    filename: join(folder, 'shops.parquet'),
    columnData: [
      { name: 'shop', data: shops.map(({ shop }) => shop) },
      { name: 'payments', data: shops.map(({ payments }) => payments) },
      { name: 'names', data: shops.map(({ names }) => names) },
    ],
    schema: [
      { name: 'root', num_children: 3 },
      {
        name: 'shop',
        type: 'BYTE_ARRAY',
        converted_type: 'UTF8',
        repetition_type: 'REQUIRED',
      },
      // A list of text.
      {
        name: 'payments',
        converted_type: 'LIST',
        repetition_type: 'REQUIRED',
        num_children: 1,
      },
      { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
      {
        name: 'element',
        type: 'BYTE_ARRAY',
        converted_type: 'UTF8',
        repetition_type: 'REQUIRED',
      },
      // A map from a language to a name.
      {
        name: 'names',
        converted_type: 'MAP',
        repetition_type: 'REQUIRED',
        num_children: 1,
      },
      { name: 'key_value', repetition_type: 'REPEATED', num_children: 2 },
      {
        name: 'key',
        type: 'BYTE_ARRAY',
        converted_type: 'UTF8',
        repetition_type: 'REQUIRED',
      },
      {
        name: 'value',
        type: 'BYTE_ARRAY',
        converted_type: 'UTF8',
        repetition_type: 'REQUIRED',
      },
    ],
  });
}

const destination = new SQLiteDestination({
  path: join(directory.path, 'shops.sqlite'),
});
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'shops',
      source: new ParquetFilesSource({
        name: 'shops',
        root,
        streams: { shops: { globs: ['**/*.parquet'] } },
      }),
      destination,
      steps: [
        new Copy({ name: 'shops' }, destination.table('shops'), {
          id: 'shops',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
  clock: globalThis,
  admission: new SemaphoreSlim(1),
});
await pipeline.run();

using database = open(destination.path, { readOnly: true });

console.log('The columns as they are stored:');
for (const row of database
  .prepare(
    `SELECT country, shop, payments, names FROM shops
     ORDER BY file, "row"`,
  )
  .iterate())
  console.log({ ...row });

console.log('A list: the shops in Jordan that take cash');
console.table(
  database
    .prepare(
      `SELECT s.shop
       FROM shops s, json_each(s.payments) payment
       WHERE s.country = 'JO' AND payment.value = 'cash'
       ORDER BY s.shop`,
    )
    .all(),
);

console.log('A map: one row for each name');
console.table(
  database
    .prepare(
      `SELECT s.shop, entry.value ->> '$.key' AS language,
              entry.value ->> '$.value' AS name
       FROM shops s, json_each(s.names) entry
       ORDER BY s.shop, entry.key`,
    )
    .all(),
);

console.log('The folder and the list: the payments of each country');
console.table(
  database
    .prepare(
      `SELECT s.country, payment.value AS payment, count(*) AS shops
       FROM shops s, json_each(s.payments) payment
       GROUP BY s.country, payment.value
       ORDER BY s.country, payment.value`,
    )
    .all(),
);
```

Output:

```
The columns as they are stored:
{
  country: 'CH',
  shop: 'Lake Cafe',
  payments: '["card","invoice"]',
  names: '[{"key":"de","value":"Seecafé"},{"key":"fr","value":"Café du Lac"}]'
}
{
  country: 'CH',
  shop: 'Old Kiosk',
  payments: '[]',
  names: '[{"key":"de","value":"Alter Kiosk"}]'
}
{
  country: 'JO',
  shop: 'Rainbow Books',
  payments: '["cash","card"]',
  names: '[{"key":"en","value":"Rainbow Books"},{"key":"fr","value":"Librairie Arc-en-ciel"}]'
}
{
  country: 'JO',
  shop: 'Jabal Bakery',
  payments: '["cash"]',
  names: '[{"key":"en","value":"Jabal Bakery"}]'
}
A list: the shops in Jordan that take cash
┌─────────┬─────────────────┐
│ (index) │ shop            │
├─────────┼─────────────────┤
│ 0       │ 'Jabal Bakery'  │
│ 1       │ 'Rainbow Books' │
└─────────┴─────────────────┘
A map: one row for each name
┌─────────┬─────────────────┬──────────┬─────────────────────────┐
│ (index) │ shop            │ language │ name                    │
├─────────┼─────────────────┼──────────┼─────────────────────────┤
│ 0       │ 'Jabal Bakery'  │ 'en'     │ 'Jabal Bakery'          │
│ 1       │ 'Lake Cafe'     │ 'de'     │ 'Seecafé'               │
│ 2       │ 'Lake Cafe'     │ 'fr'     │ 'Café du Lac'           │
│ 3       │ 'Old Kiosk'     │ 'de'     │ 'Alter Kiosk'           │
│ 4       │ 'Rainbow Books' │ 'en'     │ 'Rainbow Books'         │
│ 5       │ 'Rainbow Books' │ 'fr'     │ 'Librairie Arc-en-ciel' │
└─────────┴─────────────────┴──────────┴─────────────────────────┘
The folder and the list: the payments of each country
┌─────────┬─────────┬───────────┬───────┐
│ (index) │ country │ payment   │ shops │
├─────────┼─────────┼───────────┼───────┤
│ 0       │ 'CH'    │ 'card'    │ 1     │
│ 1       │ 'CH'    │ 'invoice' │ 1     │
│ 2       │ 'JO'    │ 'card'    │ 1     │
│ 3       │ 'JO'    │ 'cash'    │ 2     │
└─────────┴─────────┴───────────┴───────┘
```

## Why it works

The source gives a list as an array. It gives a map as an array of `{ key, value }` objects, in the order of the file, because a key can be of any type and a key can repeat ([src/fields/map-field.ts](../../src/fields/map-field.ts)). The SQLite destination keeps each of them in one column as JSON text, and `json_each` reads that text ([elt-sqlite](../../../../../destinations/sqlite/README.md#columns)).

The source also takes the text after `country=` from the path of each file, and puts it in the partition field `country` of each row of that file ([src/parquet-files-source.test.ts](../../src/parquet-files-source.test.ts)).

## Things to know

- **`json_each` has a `key` and a `value` of its own.** In the query of the map, `entry.key` is the position of the item in the list, from 0. The key of the map is `entry.value ->> '$.key'`.
- **An empty list gives no row.** `Old Kiosk` has no payments, so the last query does not count it. To keep such a row, use `LEFT JOIN json_each(s.payments) payment`.
- **A map can hold one key two times.** The source keeps both items, and the last one is the value that counts ([src/fields/map-field.ts](../../src/fields/map-field.ts)).
- **A partition field is always text.** `month=01` gives `'01'`, not the number 1. The folder `month=__HIVE_DEFAULT_PARTITION__` gives `NULL` ([src/parquet-files-source.test.ts](../../src/parquet-files-source.test.ts)).
- **Every file must have the same partition keys in the same order.** If one file has other keys, the stream has no partition field ([sdk-parquet-files](../../../../../sdks/parquet/files/README.md)).
- **A large integer or a decimal in a nested column is text.** An integer of 64 bits and a decimal keep all their digits as a JSON string. To calculate with one, use `CAST`, which can round a decimal ([src/values.test.ts](../../src/values.test.ts)).
- **The host applies the warehouse declaration before the first pass.** A load only checks it, and throws `SchemaDriftError` when it is missing or stale ([elt-sqlite](../../../../../destinations/sqlite/README.md#the-warehouse)).
