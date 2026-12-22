# Recipe: Keep the current orders, and every state that they had

**Use case.** An order goes from `pending` to `paid`. An analyst wants two answers from DuckDB: what the orders are now, and what they were before. A file of the current orders alone cannot tell the second, since each run replaces it. This destination cannot update a row by key, and it does not need to: one table is replaced by each run, and another one gets each state added.

**What you need.** A source that gives every order at each run, `ParquetDestination` and `ParquetSyncHistory`. The program reads with `@duckdb/node-api`; any tool that reads Parquet does.

## The steps

1. Make one destination for the folder.
2. Copy the stream into `orders` with `overwrite`: one file, which each run replaces.
3. Copy the same stream into `order_states` with `append`: one new file for each run. A connection copies a stream once, so the second copy has a connection of its own.
4. Read `orders` for now, and `order_states` with `union_by_name` for the past.

## The program

The program runs the pipeline, pays order 2, runs it again, and asks DuckDB three questions.

```ts title="keep-the-current-orders-and-every-state-they-had.ts"
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { DuckDBInstance } from '@duckdb/node-api';
import { SemaphoreSlim } from '@zukhruf/async';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import { ParquetDestination, ParquetSyncHistory } from '@eltjs/elt-parquet';

// What the shop says now.
let orders = [
  { id: 1, status: 'paid', price: '10.00' },
  { id: 2, status: 'pending', price: '25.50' },
];
const shop = new IterableSource({
  identity: 'shop',
  streams: {
    orders: {
      description: 'Each order of the shop, as it is now.',
      jsonSchema: {
        type: 'object',
        description: 'An order.',
        properties: {
          id: { type: 'integer', description: 'Number of the order.' },
          status: { type: 'string', description: 'pending or paid.' },
          price: {
            type: 'string',
            format: 'decimal',
            precision: 10,
            scale: 2,
            description: 'Price in dinars.',
          },
        },
        required: ['id', 'status', 'price'],
      },
      primaryKey: ['id'],
      snapshot: () => orders,
    },
  },
});

const folder = mkdtempSync(join(tmpdir(), 'lake-'));
const lake = new ParquetDestination({ url: folder });
const history = new ParquetSyncHistory();
const pipeline = new Pipeline({
  history,
  clock: globalThis,
  admission: new SemaphoreSlim(1),
  connections: [
    new Connection({
      name: 'current',
      source: shop,
      destination: lake,
      steps: [
        new Copy(shop.streams.orders, lake.table('orders'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
    }),
    new Connection({
      name: 'log',
      source: shop,
      destination: lake,
      steps: [
        new Copy(shop.streams.orders, lake.table('order_states'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'append',
        }),
      ],
    }),
  ],
});

await pipeline.run();
orders = [
  { id: 1, status: 'paid', price: '10.00' },
  { id: 2, status: 'paid', price: '25.50' },
];
await pipeline.run();

const duckdb = await (await DuckDBInstance.create(':memory:')).connect();
const show = async (title: string, sql: string) => {
  const result = await duckdb.runAndReadAll(sql);
  console.log(title, result.getRowObjectsJson());
};
await show(
  'now:',
  `SELECT * FROM read_parquet('${folder}/orders/*.parquet') ORDER BY id`,
);
await show(
  'paid in total:',
  `SELECT sum(price) AS total FROM read_parquet('${folder}/orders/*.parquet') WHERE status = 'paid'`,
);
await show(
  'every state of order 2:',
  `SELECT parse_filename(filename) AS file, status
   FROM read_parquet('${folder}/order_states/*.parquet', union_by_name = true, filename = true)
   WHERE id = 2 ORDER BY file`,
);
rmSync(folder, { recursive: true });
```

Output:

```
now: [
  { id: '1', status: 'paid', price: '10.00' },
  { id: '2', status: 'paid', price: '25.50' }
]
paid in total: [ { total: '35.50' } ]
every state of order 2: [
  { file: '000000000001.parquet', status: 'pending' },
  { file: '000000000002.parquet', status: 'paid' }
]
```

## Things to know

- **The price is exact.** The field declares its precision and scale, so the file holds a DECIMAL, and the sum has no error of a floating point number. See [Columns](../../README.md#columns).
- **The number in a file name is the order of the commits.** Sort by it to find the newest state. The files hold no time of the load, so give the stream a field with a time when you need one.
- **The log grows with each run**, also when nothing changed, since a full refresh gives every order again. For a source that gives only what is new, use `incremental` with `append`: each commit then adds only the new rows.
