# Recipe: Read the lists and objects of a stream with DuckDB

**Use case.** A shop gives products, and one product holds lists and objects: its tags, its sizes with their prices, its maker. The Parquet destination keeps each such field in one column. An analyst wants the parts as rows and columns, for example one row for each size. A query that selects the column gives the whole list or object as one value.

**What you need.** A source whose stream declares a list, a struct or an open object, `ParquetDestination` and `ParquetSyncHistory`. The program reads with `@duckdb/node-api`. The SQL uses [`unnest`](https://duckdb.org/docs/stable/sql/query_syntax/unnest), and the [list](https://duckdb.org/docs/stable/sql/functions/list), [map](https://duckdb.org/docs/stable/sql/functions/map) and [JSON](https://duckdb.org/docs/stable/data/json/json_functions) functions of DuckDB.

## The steps

1. Declare each list and object in the JSON Schema of the stream. See [the kinds of field](../../../../elt/README.md#keys-cursors-and-schemas) in elt.
2. Run the pipeline.
3. Make a view over the files of the table folder with `read_parquet`. `DESCRIBE` then gives the type of each column.
4. Read a list with `unnest(p.tags)`. It gives one row for each item. `WITH ORDINALITY` adds the place of the item, from 1.
5. Read a field of a struct with a dot, for example `maker.name`.
6. Use the two together for a list of objects: `unnest` gives the rows, and the dot gives a field of each.
7. Read a map as a list of objects, whose fields are `key` and `value`. To read one key, use `map_from_entries(attributes)['colour']`.
8. Read a key of an open object with `->>`, for example `extra ->> '$.views'`.

## The program

The source of this program gives two products. The program loads them into a temporary lake folder, then reads each kind of field with DuckDB.

```ts title="read-the-lists-and-objects-of-a-stream-with-duckdb.ts"
import { join } from 'node:path';

import { DuckDBInstance } from '@duckdb/node-api';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import { ParquetDestination, ParquetSyncHistory } from '@eltjs/elt-parquet';

// The products of a shop, with a field of each nested kind.
const shop = new IterableSource({
  identity: 'shop',
  streams: {
    products: {
      description: 'Every product of the shop.',
      jsonSchema: {
        type: 'object',
        description: 'A product of the shop.',
        properties: {
          sku: { type: 'string', description: 'Product code.' },
          // A list of scalars.
          tags: {
            type: 'array',
            items: { type: 'string' },
            description: 'Labels of the product.',
          },
          // A list of objects.
          variants: {
            type: 'array',
            items: {
              type: 'object',
              properties: {
                size: { type: 'string' },
                price: {
                  type: 'string',
                  format: 'decimal',
                  precision: 10,
                  scale: 2,
                },
              },
              required: ['size', 'price'],
            },
            description: 'Each size of the product, with its price in dinars.',
          },
          // A struct.
          maker: {
            type: 'object',
            properties: {
              name: { type: 'string' },
              city: { type: ['string', 'null'] },
            },
            required: ['name', 'city'],
            description: 'Who makes the product.',
          },
          // A map: a list of structs with a key and a value.
          attributes: {
            type: 'array',
            items: {
              type: 'object',
              properties: {
                key: { type: 'string' },
                value: { type: 'string' },
              },
              required: ['key', 'value'],
            },
            description: 'Properties of the product, by name.',
          },
          // An open object.
          extra: {
            type: 'object',
            description: 'What else the shop says, with any keys.',
          },
        },
        required: ['sku', 'tags', 'variants', 'maker', 'attributes', 'extra'],
      },
      primaryKey: ['sku'],
      snapshot: () => [
        {
          sku: 'mug',
          tags: ['kitchen', 'gift'],
          variants: [
            { size: 'S', price: '4.50' },
            { size: 'L', price: '6.25' },
          ],
          maker: { name: 'Petra Clay', city: 'Amman' },
          attributes: [
            { key: 'colour', value: 'blue' },
            { key: 'material', value: 'clay' },
          ],
          extra: { views: 120, box: { fragile: true } },
        },
        {
          sku: 'tea',
          tags: [],
          variants: [{ size: '100 g', price: '3.00' }],
          maker: { name: 'Jordan Leaf', city: null },
          attributes: [],
          extra: { views: 45 },
        },
      ],
    },
  },
});

await using folder = await new TemporaryFiles().directory('lake-');
const lake = new ParquetDestination({ url: folder.path });
await new Pipeline({
  history: new ParquetSyncHistory(),
  clock: globalThis,
  admission: new SemaphoreSlim(1),
  connections: [
    new Connection({
      name: 'shop',
      source: shop,
      destination: lake,
      steps: [
        new Copy(shop.streams.products, lake.table('products'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
    }),
  ],
}).run();

const instance = await DuckDBInstance.create(':memory:');
const duckdb = await instance.connect();
const files = join(folder.path, 'products', '*.parquet');
await duckdb.run(
  `CREATE VIEW products AS
   SELECT * FROM read_parquet('${files}', union_by_name = true)`,
);
const show = async (title: string, sql: string) => {
  const result = await duckdb.runAndReadAll(sql);
  console.log(title, result.getRowObjectsJson());
};

await show(
  'the types:',
  'SELECT column_name, column_type FROM (DESCRIBE products)',
);
await show(
  'a list:',
  `SELECT p.sku, t.tag
   FROM products AS p, unnest(p.tags) WITH ORDINALITY AS t(tag, place)
   ORDER BY p.sku, t.place`,
);
await show(
  'a list, with the products that have no tag:',
  `SELECT p.sku, t.tag
   FROM products AS p
   LEFT JOIN unnest(p.tags) WITH ORDINALITY AS t(tag, place) ON true
   ORDER BY p.sku, t.place`,
);
await show(
  'the products with one tag:',
  `SELECT sku FROM products WHERE list_contains(tags, 'gift')`,
);
await show(
  'a list of objects:',
  `SELECT p.sku, v.variant.size AS size, v.variant.price AS price
   FROM products AS p, unnest(p.variants) WITH ORDINALITY AS v(variant, place)
   ORDER BY p.sku, v.place`,
);
await show(
  'the first size, and all the sizes:',
  `SELECT sku, variants[1].size AS first,
          [variant.size FOR variant IN variants] AS sizes
   FROM products ORDER BY sku`,
);
await show(
  'a struct:',
  `SELECT sku, maker.name AS maker, maker.city AS city
   FROM products ORDER BY sku`,
);
await show(
  'a map:',
  `SELECT p.sku, a.attribute.key AS key, a.attribute.value AS value
   FROM products AS p,
        unnest(p.attributes) WITH ORDINALITY AS a(attribute, place)
   ORDER BY p.sku, a.place`,
);
await show(
  'one key of a map:',
  `SELECT sku, map_from_entries(attributes)['colour'] AS colour
   FROM products ORDER BY sku`,
);
await show(
  'an open object:',
  `SELECT sku, (extra ->> '$.views')::BIGINT AS views,
          extra ->> '$.box.fragile' AS fragile
   FROM products ORDER BY sku`,
);
duckdb.closeSync();
instance.closeSync();
```

Output:

```
the types: [
  { column_name: 'sku', column_type: 'VARCHAR' },
  { column_name: 'tags', column_type: 'VARCHAR[]' },
  {
    column_name: 'variants',
    column_type: 'STRUCT(size VARCHAR, price DECIMAL(10,2))[]'
  },
  {
    column_name: 'maker',
    column_type: 'STRUCT("name" VARCHAR, city VARCHAR)'
  },
  {
    column_name: 'attributes',
    column_type: 'STRUCT("key" VARCHAR, "value" VARCHAR)[]'
  },
  { column_name: 'extra', column_type: 'JSON' }
]
a list: [ { sku: 'mug', tag: 'kitchen' }, { sku: 'mug', tag: 'gift' } ]
a list, with the products that have no tag: [
  { sku: 'mug', tag: 'kitchen' },
  { sku: 'mug', tag: 'gift' },
  { sku: 'tea', tag: null }
]
the products with one tag: [ { sku: 'mug' } ]
a list of objects: [
  { sku: 'mug', size: 'S', price: '4.50' },
  { sku: 'mug', size: 'L', price: '6.25' },
  { sku: 'tea', size: '100 g', price: '3.00' }
]
the first size, and all the sizes: [
  { sku: 'mug', first: 'S', sizes: [ 'S', 'L' ] },
  { sku: 'tea', first: '100 g', sizes: [ '100 g' ] }
]
a struct: [
  { sku: 'mug', maker: 'Petra Clay', city: 'Amman' },
  { sku: 'tea', maker: 'Jordan Leaf', city: null }
]
a map: [
  { sku: 'mug', key: 'colour', value: 'blue' },
  { sku: 'mug', key: 'material', value: 'clay' }
]
one key of a map: [ { sku: 'mug', colour: 'blue' }, { sku: 'tea', colour: null } ]
an open object: [
  { sku: 'mug', views: '120', fragile: 'true' },
  { sku: 'tea', views: '45', fragile: null }
]
```

## Why it works

The columns are typed, and not text (commit `1793fd5ca`, #10098). A list is a Parquet [LIST](https://parquet.apache.org/docs/file-format/types/logicaltypes/#lists), a struct is a group of typed columns, and a map is a LIST of a group with `key` and `value`. Thus DuckDB knows the type of each part: `price` is a `DECIMAL(10,2)` inside its list, as it is in a column of its own. Only an open object is text, with the JSON annotation of Parquet, because its keys are not in the schema. DuckDB gives it the type `JSON`.

`unnest` in the `FROM` clause makes a table from the list of each product. A list with no items gives no rows, so `tea` is not in the first list of tags. The `LEFT JOIN` keeps `tea`, with a null tag.

A test in [`src/overwrite.test.ts`](../../src/overwrite.test.ts), "one copy loads every nested field, and a reader takes each part of them with plain SQL", reads a struct, a list of lists, a list of objects, a map and an open object from one row.

## Things to know

- **The first item of a list is number 1.** `variants[1]` is the first size. `variants[0]`, and a number after the last item, give null and no error. Probed with DuckDB 2.0.1.
- **Sort by the place to keep the order of the list.** SQL gives no order without `ORDER BY`.
- **`map_from_entries` fails when a key repeats.** DuckDB 2.0.1 says "Map keys must be unique". The list can hold a key twice, because the destination writes a map as a list. Read such a field with `unnest`. A key that is not there gives null.
- **`->>` gives text.** Thus the program casts `views` to `BIGINT`. `->` gives JSON: for the string `blue` it gives `"blue"` with its quotes.
- **A null and a missing key look the same with `->>`.** Both give null. `->` tells them apart in an open object: it gives the JSON `null` for a null, and an SQL null for a key that is not there. Probed with DuckDB 2.0.1.
- **The output shows a number of 64 bits and a decimal as text.** `getRowObjectsJson` of `@duckdb/node-api` does this. In SQL, `views` is a `BIGINT` and `price` is a `DECIMAL`.
- **An append refuses a changed shape inside a list or a struct.** Examples are a struct that gains a field, and a list whose items become text. The copy fails with `StoredRowsRefusedError` before it reads the source, and a clear of the copy lets it load again ([`src/append.test.ts`](../../src/append.test.ts)). An `overwrite` replaces the file, so it takes any change ([ADR 0005](../adr/0005-each-file-keeps-the-columns-it-was-written-with.md)).
