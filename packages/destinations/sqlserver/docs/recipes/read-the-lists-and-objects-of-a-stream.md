# Recipe: Read the lists and objects of a stream with T-SQL

**Use case.** A shop gives products, and one product holds lists and objects: its tags, its sizes with their prices, its maker. The SQL Server destination keeps each such field in one `nvarchar(max)` column of JSON text. A reader wants the parts as rows and typed columns, for example one row for each size with its price. A reader that selects the column gets the whole list or object as one text.

**What you need.** A source whose stream declares a list, a struct or an open object, a `SqlServerDestination`, and a SQL Server 2025 or Azure SQL database with row versioning on (see "Load a stream into SQL Server" in the [README](../../README.md#load-a-stream-into-sql-server)). The SQL uses [`OPENJSON`](https://learn.microsoft.com/en-us/sql/t-sql/functions/openjson-transact-sql), [`JSON_VALUE`](https://learn.microsoft.com/en-us/sql/t-sql/functions/json-value-transact-sql) and [`JSON_PATH_EXISTS`](https://learn.microsoft.com/en-us/sql/t-sql/functions/json-path-exists-transact-sql).

## The steps

1. Declare each list and object in the JSON Schema of the stream. See [the kinds of field](../../../../elt/README.md#keys-cursors-and-schemas) in elt.
2. Apply the warehouse declaration, and run the pipeline.
3. Read `data_type` in `marts.catalog`. It gives the shape of each column.
4. Read a field of a struct with `JSON_VALUE`, for example `JSON_VALUE(maker, '$.name')`. It gives text. Cast it when the field is not text: `CAST(JSON_VALUE(maker, '$.since') AS int)`.
5. Read the items of a list with `CROSS APPLY OPENJSON(p.tags) AS t`. It gives one row for each item. `t.[value]` is the item, and `t.[key]` is its place, from 0, as text. Cast the place to `int`, and sort by it.
6. Read a list of structs with `OPENJSON(p.variants) WITH (…)`. The `WITH` clause names each field, its SQL Server type and its path.
7. Read a map, which is a list of key and value objects, in the same way. Then select the key in the `WHERE` clause.
8. Find the rows whose list holds a value with `EXISTS` over `OPENJSON`.
9. Count the items of a list with `(SELECT COUNT(*) FROM OPENJSON(variants))`.
10. Read the keys that you know of an open object with `OUTER APPLY OPENJSON(p.extra) WITH (…)`. Add `AS JSON` to a key that holds a list or an object. Ask whether a key is there with `JSON_PATH_EXISTS`.

## The program

The source of this program gives three products: one with tags, one whose tags are null, and one whose list of tags is empty. The program applies the warehouse declaration, loads the products, then reads each kind of field from `marts.products`. Build the packages with `npx nx run-many -t build -p elt elt-sqlserver`, then run the program from `packages/destinations/sqlserver` as `node read-lists-and-objects.ts`.

Start a SQL Server first, and make a database with row versioning on:

```sh
export SQLSERVER_PASSWORD='Recipe-Passw0rd'
docker run -d --name elt-lists-recipe -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e MSSQL_SA_PASSWORD="$SQLSERVER_PASSWORD" -p 127.0.0.1:14339:1433 mcr.microsoft.com/mssql/server:2025-CU11-ubuntu-24.04
until docker exec elt-lists-recipe /opt/mssql-tools18/bin/sqlcmd -C -b -U sa -P "$SQLSERVER_PASSWORD" -Q 'SELECT 1' > /dev/null 2>&1; do sleep 1; done
docker exec elt-lists-recipe /opt/mssql-tools18/bin/sqlcmd -C -b -U sa -P "$SQLSERVER_PASSWORD" -Q 'CREATE DATABASE warehouse; ALTER DATABASE warehouse SET READ_COMMITTED_SNAPSHOT ON; ALTER DATABASE warehouse SET ALLOW_SNAPSHOT_ISOLATION ON'
```

```ts title="read-lists-and-objects.ts"
import { SemaphoreSlim } from '@zukhruf/async';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  connectDestination,
  warehouse,
} from '@eltjs/elt-sqlserver';

const password = process.env['SQLSERVER_PASSWORD'];
if (password === undefined) throw new Error('Set SQLSERVER_PASSWORD');
const login: SqlServerLogin = {
  server: '127.0.0.1',
  port: 14339,
  database: 'warehouse',
  signIn: { kind: 'password', user: 'sa', password },
  // SQL Server in Docker signs its own certificate.
  trustServerCertificate: true,
};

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
          // A map, as a list of key and value objects.
          labels: {
            type: 'array',
            items: {
              type: 'object',
              properties: {
                key: { type: 'string' },
                value: { type: 'string' },
              },
              required: ['key', 'value'],
            },
            description: 'The name of the product in each language.',
          },
          // An open object.
          extra: {
            type: 'object',
            description: 'What else the shop says, with any keys.',
          },
        },
        required: ['sku', 'tags', 'variants', 'maker', 'labels', 'extra'],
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
          labels: [
            { key: 'en', value: 'Mug' },
            { key: 'de', value: 'Becher' },
          ],
          extra: { fragile: true, box: { grams: 420 } },
        },
        {
          sku: 'pen',
          tags: null,
          variants: [{ size: 'one', price: '1.20' }],
          maker: { name: 'Blue Ink', since: 2011 },
          labels: [{ key: 'en', value: 'Pen' }],
          extra: {},
        },
        {
          sku: 'tea',
          tags: [],
          variants: [{ size: '100 g', price: '3.00' }],
          maker: { name: 'Jordan Leaf', since: null },
          labels: [],
          extra: { origin: 'Ajloun' },
        },
      ],
    },
  },
});

const destination = new SqlServerDestination({ login });
await using sql = connectDestination(destination);

// The host applies the warehouse declaration before the first pass.
await warehouse.apply(sql, { rows: 'keep' });
await new Pipeline({
  clock: globalThis,
  history: new SqlServerSyncHistory({ login }),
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

const show = async (title: string, query: string) =>
  console.log(title, await sql.query(query, {}));

await show(
  'the shapes',
  `SELECT name, data_type FROM marts.catalog
   WHERE name IN (N'products.tags', N'products.variants', N'products.maker',
                  N'products.labels', N'products.extra')
   ORDER BY name`,
);
await show(
  'the stored text',
  `SELECT tags, maker FROM marts.products WHERE sku = N'mug'`,
);
await show(
  'a field of a struct',
  `SELECT sku, JSON_VALUE(maker, '$.name') AS maker,
     CAST(JSON_VALUE(maker, '$.since') AS int) AS since
   FROM marts.products ORDER BY sku`,
);
await show(
  'the items of a list, in order',
  `SELECT p.sku, t.[value] AS tag, CAST(t.[key] AS int) AS place
   FROM marts.products AS p CROSS APPLY OPENJSON(p.tags) AS t
   ORDER BY p.sku, place`,
);
await show(
  'the items of a list, with the products that have none',
  `SELECT p.sku, t.[value] AS tag
   FROM marts.products AS p OUTER APPLY OPENJSON(p.tags) AS t
   ORDER BY p.sku, CAST(t.[key] AS int)`,
);
await show(
  'the fields of a list of structs',
  `SELECT p.sku, v.size, CONVERT(varchar(20), v.price) AS price
   FROM marts.products AS p
     CROSS APPLY OPENJSON(p.variants)
       WITH (size nvarchar(20) '$.size', price decimal(10, 2) '$.price') AS v
   ORDER BY p.sku, v.price`,
);
await show(
  'the value of one key of a map',
  `SELECT p.sku, l.[value] AS german
   FROM marts.products AS p
     CROSS APPLY OPENJSON(p.labels)
       WITH ([key] nvarchar(10) '$.key', [value] nvarchar(max) '$.value') AS l
   WHERE l.[key] = N'de'`,
);
await show(
  'the products with the tag gift',
  `SELECT sku FROM marts.products
   WHERE EXISTS (SELECT 1 FROM OPENJSON(tags) WHERE [value] = N'gift')`,
);
await show(
  'the length of a list',
  `SELECT sku,
     CASE WHEN tags IS NOT NULL
       THEN (SELECT COUNT(*) FROM OPENJSON(tags)) END AS tags,
     (SELECT COUNT(*) FROM OPENJSON(variants)) AS variants
   FROM marts.products ORDER BY sku`,
);
await show(
  'the keys of an open object',
  `SELECT p.sku, e.fragile, e.grams, e.box,
     JSON_PATH_EXISTS(p.extra, '$.origin') AS has_origin
   FROM marts.products AS p
     OUTER APPLY OPENJSON(p.extra)
       WITH (fragile bit '$.fragile', grams int '$.box.grams',
             box nvarchar(max) '$.box' AS JSON) AS e
   ORDER BY p.sku`,
);
```

Output (SQL Server 2025 RTM-CU11, Developer Edition, from the image `mcr.microsoft.com/mssql/server:2025-CU11-ubuntu-24.04`):

```
the shapes [
  { name: 'products.extra', data_type: 'json' },
  {
    name: 'products.labels',
    data_type: 'struct(key text, value text)[]'
  },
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
the stored text [
  {
    tags: '["kitchen","gift"]',
    maker: '{"name":"Petra Clay","since":1998}'
  }
]
a field of a struct [
  { sku: 'mug', maker: 'Petra Clay', since: 1998 },
  { sku: 'pen', maker: 'Blue Ink', since: 2011 },
  { sku: 'tea', maker: 'Jordan Leaf', since: null }
]
the items of a list, in order [
  { sku: 'mug', tag: 'kitchen', place: 0 },
  { sku: 'mug', tag: 'gift', place: 1 }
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
the value of one key of a map [ { sku: 'mug', german: 'Becher' } ]
the products with the tag gift [ { sku: 'mug' } ]
the length of a list [
  { sku: 'mug', tags: 2, variants: 2 },
  { sku: 'pen', tags: null, variants: 1 },
  { sku: 'tea', tags: 0, variants: 1 }
]
the keys of an open object [
  {
    sku: 'mug',
    fragile: true,
    grams: 420,
    box: '{"grams":420}',
    has_origin: 0
  },
  { sku: 'pen', fragile: null, grams: null, box: null, has_origin: 0 },
  { sku: 'tea', fragile: null, grams: null, box: null, has_origin: 1 }
]
```

## Why it works

Each list, struct and open object is one `nvarchar(max)` column of JSON text, with a `CHECK` that the text is a JSON array or a JSON object, so the JSON functions of SQL Server read each part (commit `e5b73f158`, #10098). The column does not have the `json` type, because that type stores 2.5e-20 as 0 and refuses 1e37 (#10127, `src/sql-server-column.ts`). See [Columns](../../README.md#columns).

`OPENJSON` makes a table from a list, and `APPLY` calls it for each product. Without `WITH`, it gives the columns `key`, `value` and `type`. With `WITH`, it gives the columns that the clause names, each cast to its type.

A list that is empty and a list that is `NULL` both give no rows, so `CROSS APPLY` leaves out `pen` and `tea`. `OUTER APPLY` keeps them, with a null tag. `COUNT(*)` over `OPENJSON` gives 0 for both, so the program counts the tags only where the column is not `NULL`: the result is 0 for the empty list of `tea`, and `NULL` for `pen`.

An open object with no keys also gives no row, with or without `WITH`. `OUTER APPLY` keeps `pen`, whose `extra` is `{}`.

The tests in [`src/nested-values.test.ts`](../../src/nested-values.test.ts) read structs, lists, lists of structs, maps and open objects with `OPENJSON` and `JSON_VALUE`.

## Things to know

The facts marked "probed" were read on SQL Server 2025 (RTM-CU11) in Docker.

- **SQL gives no order without `ORDER BY`.** Sort by `CAST([key] AS int)` to keep the order of the list. `[key]` is text, so without the cast the place 10 comes before 2 (probed). A `WITH` clause gives no `key` column.
- **`JSON_VALUE` gives `NULL` for a text above 4,000 characters, and for a list or an object.** Read a long text with `OPENJSON … WITH (note nvarchar(max) '$.note')`, and a list or an object with `JSON_QUERY` or `AS JSON` (probed).
- **A `WITH` type that is too short cuts the text, with no error.** `nvarchar(3)` reads `abcdef` as `abc`. Use `nvarchar(max)` when you do not know the length (probed).
- **A null and a missing key look the same with `JSON_VALUE`.** Both give `NULL`. `JSON_PATH_EXISTS` gives 1 when the key is there, also when its value is null, and 0 when it is not (probed).
- **The name of a key has a case, and a comparison of values may have none.** `JSON_VALUE(maker, '$.Name')` is `NULL`. But `[value] = N'GIFT'` finds `gift` in a database with the default collation of the server in this recipe, `SQL_Latin1_General_CP1_CI_AS`. Add `COLLATE Latin1_General_100_BIN2` to compare exactly (probed).
- **A null list is in the result of `NOT EXISTS`.** The products without the tag `gift` are `pen` and `tea`. Add `tags IS NOT NULL` to leave out `pen` (probed).
- **A cast of a value that does not fit fails the query.** The destination checks each value of a declared shape, but a value in an open object can be of any type. Read it as text, and use `TRY_CAST`, which gives `NULL` (probed).
- **A `float` reads 5e-324 as 0.** The stored text keeps the number (`src/nested-values.test.ts`).
- **The driver gives a `decimal` as a JavaScript number.** The program converts the price to text, so `4.50` keeps its digits. Without the conversion, the same program printed `4.5`.
- **The host applies the warehouse declaration before the first pass.** A load only checks it. See [The warehouse](../../README.md#the-warehouse).
