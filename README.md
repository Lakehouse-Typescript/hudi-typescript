# Hudi TypeScript — Read and write Apache Hudi tables

Upsert records, query earlier snapshots and read incremental changes in Apache Hudi. Write tables from Node.js, Bun or Deno and read them in browsers, Spark or hudi-rs.

Node.js 22.15+ · [`hudi-typescript` on npm](https://www.npmjs.com/package/hudi-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

```sh
npm install hudi-typescript
```

Save this as `example.mjs` in a fresh directory. Each trip has a stable `id`, and `ts` determines which fare is current.

```js
import { createTable, s } from 'hudi-typescript';

const schema = s.struct({
  id: s.string(),
  city: s.string(),
  fare: s.double(),
  ts: s.long(),
});

const trips = await createTable('./trips', schema, {
  type: 'merge-on-read',
  recordKey: 'id',
  partitionBy: 'city',
  orderingFields: 'ts',
});

const first = await trips.upsert([
  { id: 'a', city: 'hanoi', fare: 4.5, ts: 1 },
  { id: 'b', city: 'paris', fare: 12, ts: 1 },
]);
const second = await first.upsert([{ id: 'a', city: 'hanoi', fare: 5, ts: 2 }]);

console.log(await second.read({ columns: ['id', 'fare'], where: 'fare < 10' }));
```

Run `node example.mjs`. The query returns `[{ id: 'a', fare: 5 }]`. The second upsert raises the Hanoi fare from 4.5 to 5, and the filter selects trips below 10.

## Guides

[Compare snapshots](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/GUIDE.md#compare-snapshots) · [Table maintenance](docs/guide.md) · [Spark and hudi-rs interoperability](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/parity/README.md) · [Development](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/GUIDE.md#development)
