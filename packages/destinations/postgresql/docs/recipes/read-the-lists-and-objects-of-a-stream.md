# Recipe: Read the lists and objects of a stream with SQL

**Use case.** A shop gives products, and one product holds lists and objects: its tags, its sizes with their prices, its maker. The Postgres destination keeps each such field in one `jsonb` column. A reader wants the parts as rows and typed columns, for example one row for each size with its price. A reader that selects the column gets the whole list or object as one value.

**What you need.** A source whose stream declares a list, a struct or an open object, a `PostgresDestination`, and a Postgres server. The SQL uses `->>`, `?`, `@>`, `jsonb_array_elements`, `jsonb_array_elements_text` and `jsonb_array_length`, which are [JSON functions and operators of Postgres](https://www.postgresql.org/docs/18/functions-json.html).

## The steps

1. Declare each list and object in the JSON Schema of the stream. See [the kinds of field](../../../../elt/README.md#keys-cursors-and-schemas) in elt.
2. Apply the warehouse declaration, and run the pipeline.
3. Read `data_type` in `marts.catalog`. It gives the shape of each column.
4. Read a field of a struct with `->>`, for example `maker->>'name'`. It gives text. Cast it when the field is not text: `(maker->>'since')::int`.
5. Read the items of a list of text with `jsonb_array_elements_text(p.tags)`. It gives one row for each item. Add `WITH ORDINALITY` to get the place of each item, from 1, and sort by it.
6. Read a list of structs with `jsonb_array_elements(p.variants)`. Then read a field of each item with `->>`.
7. Find the rows whose list holds a value. Use `tags ? 'gift'` for a list of text, and `variants @> '[{"size": "L"}]'` for a list of structs.
8. Count the items of a list with `jsonb_array_length(tags)`.

## The program

The source of this program gives three products: one with tags, one whose tags are null, and one whose list of tags is empty. The program applies the warehouse declaration, loads the products, then reads each kind of field from `marts.products`. Build the packages with `npx nx run-many -t build -p elt elt-postgresql`, then run the program from `packages/destinations/postgresql` as `node read-lists-and-objects.ts`.

Start a Postgres server first. The image is the one that the other recipes of the package use:

```sh
docker run -d --name elt-lists-recipe -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:55433:5432 pgvector/pgvector:pg18
until docker exec elt-lists-recipe pg_isready -q -h 127.0.0.1; do sleep 1; done
export DATABASE_URL=postgres://postgres:postgres@127.0.0.1:55433/postgres
```

```ts title="read-lists-and-objects.ts"
import { SemaphoreSlim } from '@zukhruf/async';
import postgres from 'postgres';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from '@eltjs/elt-postgresql';

const url = process.env['DATABASE_URL'];
if (url === undefined) throw new Error('Set DATABASE_URL');

await using clients = new AsyncDisposableStack();
const sql = clients.adopt(
  postgres(url, { max: 1, onnotice: () => {} }),
  (client) => client.end(),
);

// The host applies the warehouse declaration before the first pass.
await warehouse.apply(postgresSession(sql), { rows: 'keep' });

// The products of a shop, with a field of each nested kind.
const source = new IterableSource({
  identity: 'shop',
  streams: {
    products: {
      description: 'Every product of the shop.',
      jsonSchema: {
        type: 'object',
        description: 'A product of the shop.',
        properties: {
          sku: { type: 'string', description: 'Product code.' },
          // A list of text, or null when the shop gives none.
          tags: {
            type: ['array', 'null'],
            items: { type: 'string' },
            description: 'Labels of the product, the most important first.',
          },
          // A list of structs.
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
            description: 'Each size of the product, with its price.',
          },
          // A struct.
          maker: {
            type: 'object',
            properties: {
              name: { type: 'string' },
              since: { type: ['integer', 'null'] },
            },
            required: ['name', 'since'],
            description: 'Who makes the product, and since which year.',
          },
          // An open object.
          extra: {
            type: 'object',
            description: 'What else the shop says, with any keys.',
          },
        },
        required: ['sku', 'tags', 'variants', 'maker', 'extra'],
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
          maker: { name: 'Petra Clay', since: 1998 },
          extra: { fragile: true, box: { grams: 420 } },
        },
        {
          sku: 'pen',
          tags: null,
          variants: [{ size: 'one', price: '1.20' }],
          maker: { name: 'Blue Ink', since: 2011 },
          extra: {},
        },
        {
          sku: 'tea',
          tags: [],
          variants: [{ size: '100 g', price: '3.00' }],
          maker: { name: 'Jordan Leaf', since: null },
          extra: { origin: 'Ajloun' },
        },
      ],
    },
  },
});

const destination = new PostgresDestination({ url });
await new Pipeline({
  clock: globalThis,
  history: new PostgresSyncHistory({ url }),
  connections: [
    new Connection({
      name: 'shop',
      source,
      destination,
      steps: [new Copy(source.streams.products, destination.table('products'))],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();

console.log('the shapes', [
  ...(await sql`
    SELECT name, data_type FROM marts.catalog
    WHERE name IN ('products.tags', 'products.variants',
                   'products.maker', 'products.extra')
    ORDER BY name`),
]);
console.log('a field of a struct', [
  ...(await sql`
    SELECT sku, maker->>'name' AS maker, (maker->>'since')::int AS since
    FROM marts.products ORDER BY sku`),
]);
console.log('the items of a list, in order', [
  ...(await sql`
    SELECT p.sku, t.tag, t.place::int AS place
    FROM marts.products AS p,
      jsonb_array_elements_text(p.tags) WITH ORDINALITY AS t (tag, place)
    ORDER BY p.sku, t.place`),
]);
console.log('the items of a list, with the products that have none', [
  ...(await sql`
    SELECT p.sku, t.tag
    FROM marts.products AS p
      LEFT JOIN jsonb_array_elements_text(p.tags)
        WITH ORDINALITY AS t (tag, place) ON true
    ORDER BY p.sku, t.place`),
]);
console.log('the fields of a list of structs', [
  ...(await sql`
    SELECT p.sku, v.item->>'size' AS size,
      (v.item->>'price')::numeric(10, 2) AS price
    FROM marts.products AS p,
      jsonb_array_elements(p.variants) WITH ORDINALITY AS v (item, place)
    ORDER BY p.sku, v.place`),
]);
console.log('the products with the tag gift', [
  ...(await sql`SELECT sku FROM marts.products WHERE tags ? 'gift'`),
]);
console.log('the products with a size L', [
  ...(await sql`
    SELECT sku FROM marts.products WHERE variants @> '[{"size": "L"}]'`),
]);
console.log('the length of a list', [
  ...(await sql`
    SELECT sku, jsonb_array_length(tags) AS tags,
      jsonb_array_length(variants) AS variants
    FROM marts.products ORDER BY sku`),
]);
console.log('the keys of an open object', [
  ...(await sql`
    SELECT sku, (extra->>'fragile')::boolean AS fragile,
      (extra->'box'->>'grams')::int AS grams, extra ? 'origin' AS has_origin
    FROM marts.products ORDER BY sku`),
]);
```

Output (PostgreSQL 18.7, from the image `pgvector/pgvector:pg18`):

```
the shapes [
  { name: 'products.extra', data_type: 'json' },
  {
    name: 'products.maker',
    data_type: 'struct(name text, since integer?)'
  },
  { name: 'products.tags', data_type: 'text[]' },
  {
    name: 'products.variants',
    data_type: 'struct(price decimal(10,2), size text)[]'
  }
]
a field of a struct [
  { sku: 'mug', maker: 'Petra Clay', since: 1998 },
  { sku: 'pen', maker: 'Blue Ink', since: 2011 },
  { sku: 'tea', maker: 'Jordan Leaf', since: null }
]
the items of a list, in order [
  { sku: 'mug', tag: 'kitchen', place: 1 },
  { sku: 'mug', tag: 'gift', place: 2 }
]
the items of a list, with the products that have none [
  { sku: 'mug', tag: 'kitchen' },
  { sku: 'mug', tag: 'gift' },
  { sku: 'pen', tag: null },
  { sku: 'tea', tag: null }
]
the fields of a list of structs [
  { sku: 'mug', size: 'S', price: '4.50' },
  { sku: 'mug', size: 'L', price: '6.25' },
  { sku: 'pen', size: 'one', price: '1.20' },
  { sku: 'tea', size: '100 g', price: '3.00' }
]
the products with the tag gift [ { sku: 'mug' } ]
the products with a size L [ { sku: 'mug' } ]
the length of a list [
  { sku: 'mug', tags: 2, variants: 2 },
  { sku: 'pen', tags: null, variants: 1 },
  { sku: 'tea', tags: 0, variants: 1 }
]
the keys of an open object [
  { sku: 'mug', fragile: true, grams: 420, has_origin: false },
  { sku: 'pen', fragile: null, grams: null, has_origin: false },
  { sku: 'tea', fragile: null, grams: null, has_origin: true }
]
```

## Why it works

Each list, struct and open object is one `jsonb` column, so the functions and operators of `jsonb` read each part (commit `2dde1736f`, #10098). See [Columns](../../README.md#columns).

`jsonb_array_elements_text` and `jsonb_array_elements` make a table from a list, and the join calls them for each product. The first gives each item as text. The second gives each item as `jsonb`, so `->>` can read its fields. `WITH ORDINALITY` adds the place of the item as the last column.

A list that is empty and a list that is `NULL` both give no rows, so `pen` and `tea` are not in the first list of tags. The `LEFT JOIN … ON true` keeps them, with a null tag. `jsonb_array_length` tells the two apart: it gives 0 for the empty list of `tea`, and `NULL` for `pen`.

`->>` gives text, and `NULL` for a JSON null. Thus `since` of `tea` is `null` after the cast too. The price is a `decimal`, which elt carries as a string, so the cast to `numeric(10, 2)` gives each digit.

The tests in [`src/nested-values.test.ts`](../../src/nested-values.test.ts) and [`src/index.test.ts`](../../src/index.test.ts) read lists, structs and lists of structs with the same functions.

## Things to know

- **SQL gives no order without `ORDER BY`.** Sort by the place that `WITH ORDINALITY` gives to keep the order of the list.
- **A null list is not in the result of `NOT`.** `tags ? 'gift'` is `NULL` for `pen`, so `WHERE NOT tags ? 'gift'` gives only `tea`. Write `(tags ? 'gift') IS NOT TRUE` to get `pen` too. Probed on PostgreSQL 18.7 with the rows of this program.
- **`?` finds only strings.** `'[1, 2]'::jsonb ? '1'` is false. Use `@>` for a list of numbers: `'[1, 2]'::jsonb @> '1'` is true. Probed with the same version.
- **A null and a missing key look the same with `->>`.** Both give `NULL`. In an open object, `extra ? 'origin'` is true when the key is there, also when its value is null. Probed with the same version.
- **An integer above 2^53 - 1 loses digits when JavaScript reads the whole column.** The driver `postgres` parses `jsonb` as JSON, so 9007199254740993 reads as 9007199254740992. `->>` gives the text with each digit. Probed with the same version and Node.js 26.15.0. An `int64` or a `decimal` that the stream declares stays exact, because elt carries it as a string (`src/nested-values.test.ts`).
- **Some dates do not cast.** A date in a list or an object is the ISO text that the source gave. The date input of Postgres takes no year 0000, so `'0000-03-01'` stays text for a reader (`src/index.test.ts`).
- **The list functions fail on an object.** `jsonb_array_elements` of an object fails with "cannot extract elements from an object", and `jsonb_array_length` with "cannot get array length of a non-array". The destination checks each value of a declared list, but a value in an open object can be of any type. Check it with `jsonb_typeof` first. Probed with the same version.
- **The host applies the warehouse declaration before the first pass.** A load only checks it. See [Apply the warehouse](../../README.md#apply-the-warehouse).
