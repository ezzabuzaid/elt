# Recipe: Read the lists and objects of a loaded file with SQL

**Use case.** A shop gives products, and one product holds lists and objects: its tags, its sizes with their prices, its maker. The SQLite destination keeps each such field in one `TEXT` column of JSON. A reader wants the parts as rows and columns, for example one row for each size. A reader that selects the column gets one string.

**What you need.** A source whose stream declares a list, a struct or an open object, and a `SQLiteDestination`. The SQL uses `json_each`, `->` and `->>`, which are [JSON functions of SQLite](https://www.sqlite.org/json1.html).

## The steps

1. Declare each list and object in the JSON Schema of the stream. See [the kinds of field](../../../../elt/README.md#keys-cursors-and-schemas) in elt.
2. Run the pipeline.
3. Read `data_type` in the `catalog` view. It gives the shape of each column.
4. Read a list with `json_each(p.tags)`. It gives one row for each item: `value` is the item, and `key` is its place from 0.
5. Read a field of an object with `->>`, for example `maker ->> '$.name'`.
6. Use the two together for a list of objects: `json_each` gives the rows, and `value ->> '$.size'` gives a field of each.
7. Read a map as a list of objects. Its fields are `key` and `value`.

## The program

The source of this program gives two products. The program loads them into a temporary SQLite file, then reads each kind of field. The last query reads an integer that a JavaScript number does not hold safely.

```ts title="read-lists-and-objects.ts"
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Pipeline,
  Source,
  Stream,
  type Upstream,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

// The products of a shop, with a field of each nested kind.
class Shop extends Source {
  readonly identity = 'shop';
  readonly products = new Stream({
    name: 'products',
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
              cents: { type: 'integer' },
            },
            required: ['size', 'cents'],
          },
          description: 'Each size of the product, with its price in cents.',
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
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.products]);

  override coverage() {
    return { description: 'Every product of the shop.', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(configuration: CopyConfiguration) {
    const stream = configuration.stream.name;
    yield {
      stream,
      data: {
        sku: 'mug',
        tags: ['kitchen', 'gift'],
        variants: [
          { size: 'S', cents: 450 },
          { size: 'L', cents: 625 },
        ],
        maker: { name: 'Petra Clay', city: 'Amman' },
        attributes: [
          { key: 'colour', value: 'blue' },
          { key: 'material', value: 'clay' },
        ],
        // 2 to the power 53, one more than Number.MAX_SAFE_INTEGER.
        extra: { views: 9007199254740992, fragile: true },
      },
    };
    yield {
      stream,
      data: {
        sku: 'tea',
        tags: [],
        variants: [{ size: '100 g', cents: 300 }],
        maker: { name: 'Jordan Leaf', city: null },
        attributes: [],
        extra: { views: 120 },
      },
    };
  }
}

await using folder = await new TemporaryFiles().directory('elt-nested-');
const source = new Shop();
const destination = new SQLiteDestination({
  path: join(folder.path, 'shop.sqlite'),
});
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
await new Pipeline({
  clock: globalThis,
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'shop',
      source,
      destination,
      steps: [new Copy(source.products, destination.table('products'))],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();

using database = open(destination.path, { readOnly: true });
const show = (title: string, sql: string) =>
  console.log(
    title,
    database
      .prepare(sql)
      .all()
      .map((row) => ({ ...row })),
  );

show(
  'the shapes',
  `SELECT name, data_type FROM catalog
   WHERE name IN ('products.tags', 'products.variants', 'products.maker',
                  'products.attributes', 'products.extra')
   ORDER BY name`,
);
show('the stored text', "SELECT tags, maker FROM products WHERE sku = 'mug'");
show(
  'a list',
  `SELECT p.sku, t.value AS tag
   FROM products AS p, json_each(p.tags) AS t
   ORDER BY p.sku, t.key`,
);
show(
  'a list, with the products that have no tag',
  `SELECT p.sku, t.value AS tag
   FROM products AS p LEFT JOIN json_each(p.tags) AS t
   ORDER BY p.sku, t.key`,
);
show(
  'a list of objects',
  `SELECT p.sku, v.value ->> '$.size' AS size, v.value ->> '$.cents' AS cents
   FROM products AS p, json_each(p.variants) AS v
   ORDER BY p.sku, v.key`,
);
show(
  'a struct',
  `SELECT sku, maker ->> '$.name' AS maker, maker ->> '$.city' AS city
   FROM products ORDER BY sku`,
);
show(
  'a map',
  `SELECT p.sku, a.value ->> '$.key' AS key, a.value ->> '$.value' AS value
   FROM products AS p, json_each(p.attributes) AS a
   ORDER BY p.sku, a.key`,
);
show(
  'one key of a map',
  `SELECT p.sku FROM products AS p
   WHERE EXISTS (
     SELECT 1 FROM json_each(p.attributes) AS a
     WHERE a.value ->> '$.key' = 'colour' AND a.value ->> '$.value' = 'blue')`,
);

// An integer above Number.MAX_SAFE_INTEGER.
const views = database.prepare(
  "SELECT extra ->> '$.views' AS views FROM products WHERE sku = 'mug'",
);
try {
  views.get();
} catch (error) {
  if (!(error instanceof RangeError)) throw error;
  console.log('a large integer', error.name, error.message);
}
views.setReadBigInts(true);
console.log('a large integer, as a bigint', { ...views.get() });
```

Output:

```
the shapes [
  {
    name: 'products.attributes',
    data_type: 'struct(key text, value text)[]'
  },
  { name: 'products.extra', data_type: 'json' },
  {
    name: 'products.maker',
    data_type: 'struct(city text?, name text)'
  },
  { name: 'products.tags', data_type: 'text[]' },
  {
    name: 'products.variants',
    data_type: 'struct(cents integer, size text)[]'
  }
]
the stored text [
  {
    tags: '["kitchen","gift"]',
    maker: '{"city":"Amman","name":"Petra Clay"}'
  }
]
a list [ { sku: 'mug', tag: 'kitchen' }, { sku: 'mug', tag: 'gift' } ]
a list, with the products that have no tag [
  { sku: 'mug', tag: 'kitchen' },
  { sku: 'mug', tag: 'gift' },
  { sku: 'tea', tag: null }
]
a list of objects [
  { sku: 'mug', size: 'S', cents: 450 },
  { sku: 'mug', size: 'L', cents: 625 },
  { sku: 'tea', size: '100 g', cents: 300 }
]
a struct [
  { sku: 'mug', maker: 'Petra Clay', city: 'Amman' },
  { sku: 'tea', maker: 'Jordan Leaf', city: null }
]
a map [
  { sku: 'mug', key: 'colour', value: 'blue' },
  { sku: 'mug', key: 'material', value: 'clay' }
]
one key of a map [ { sku: 'mug' } ]
a large integer RangeError Value is too large to be represented as a JavaScript number: 9007199254740992
a large integer, as a bigint { views: 9007199254740992n }
```

## Why it works

Each list, struct and open object is one `TEXT` column with a `CHECK` that keeps a JSON array or a JSON object in it (commit `858493d06`, #10098). Thus `json_each` and `->>` always get valid JSON. The destination writes the keys of an object in sorted order, so the text of `maker` has `city` before `name`.

`json_each` is a table-valued function: it makes a table from its argument. The join calls it for each product. A list with no items gives no rows, so `tea` is not in the first list of tags. The `LEFT JOIN` keeps `tea`, with a null tag.

`->>` gives an SQL value: `TEXT` for a string, `INTEGER` or `REAL` for a number, and `NULL` for a JSON null. Thus the city of `tea` is `null`, and `cents` is a number.

The tests in [`src/nested-values.test.ts`](../../src/nested-values.test.ts) read a list of lists, a list of objects, a struct and a map with the same SQL.

## Things to know

- **`node:sqlite` throws for a JSON integer that a JavaScript number does not hold safely.** `->>`, `json_extract` and the `value` of `json_each` give an SQL `INTEGER` for a JSON integer up to 2^63 - 1. When it is above 2^53 - 1, `node:sqlite` throws a `RangeError` with the code `ERR_OUT_OF_RANGE`, and the query gives no rows. The same is true below -(2^53 - 1). Call [`setReadBigInts(true)`](https://nodejs.org/api/sqlite.html#statementsetreadbigintsenabled) on the statement to get each integer of the row as a `bigint`. A read of the whole column does not throw, because the column is text. Probed with Node.js 26.15.0 and SQLite 3.54.1.
- **An integer above 2^63 - 1 loses digits with `->>`.** SQLite gives it as a `REAL`, so 9223372036854775808 reads as 9223372036854776000 in JavaScript. `->` gives the JSON text with all its digits. Probed with the same versions.
- **An `int64` or a `decimal` inside a list or an object stays exact.** elt carries it as a string, so `->>` gives `TEXT` with each digit, and no error. The field `exact` of a test in [`src/nested-values.test.ts`](../../src/nested-values.test.ts) holds 9223372036854775807 and a decimal of 38 digits.
- **`->` gives JSON, and `->>` gives an SQL value.** For the string `blue`, `->` gives `"blue"` with its quotes. Compare with `->>`. A JSON `true` is `1` with `->>`, and `true` as text with `->`.
- **A null and a missing key look the same with `->>`.** Both give `NULL`. In an open object, `->` tells them apart: it gives the text `null` for a JSON null, and `NULL` for a key that is not there.
- **Name the view before each column.** `json_each` has columns of its own, such as `id`, `key`, `value` and `type`. When the reader view has an `id` too, a plain `id` fails with "ambiguous column name: id". Write `p.id`.
- **Sort by `key` to keep the order of the list.** SQL gives no order without `ORDER BY`.
- **The host applies the warehouse declaration before the first pass.** A load only checks it, and throws `SchemaDriftError` when an object is missing or stale ([elt-sqlite](../../README.md#the-warehouse)).
