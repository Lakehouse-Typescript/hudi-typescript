# Hudi TypeScript — Apache Hudi tables and upserts

Read and write Apache Hudi tables in TypeScript and JavaScript, with upserts, time travel, and incremental reads. Look up records by key and follow changes on the Hudi timeline. Read and write on Node.js, Bun, or Deno, read in browsers, and share tables with Spark and hudi-rs.

[![npm version](https://img.shields.io/npm/v/hudi-typescript)](https://www.npmjs.com/package/hudi-typescript)
[![license](https://img.shields.io/npm/l/hudi-typescript)](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/hudi-typescript)](https://www.npmjs.com/package/hudi-typescript)

[Quick start](#quick-start) · [Workflows](#what-you-can-do) · [Features](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/FEATURES.md) · [Guide](#documentation) · [Development](#development) · [License](#license)

## Quick start

The trips example uses `id` to identify a record and `ts` to order updates.
Keep the same ID when changing a fare so you can compare versions of one trip.

The installed command is `hudi`. Its aliases are `hudi-ts` and `hudi-typescript`.

Use Node.js 22.15 or later, Bun, or Deno. Install the package:

```sh
npm install hudi-typescript
```

Save this example as `example.mjs` in a directory with room for a new
`trips` table. Run `node example.mjs`. The result is `[{ id: 'a', fare: 5 }]`.
The second upsert has a later `ts`, so the query sees the updated fare.
The Paris trip falls outside the price filter.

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

`createTable()` creates the table folder. `upsert()` adds rows and replaces
those with the same key, then returns a handle to the table as it is after the
commit. `read()` returns rows, typed by the schema.

### Filter by an exact value

The same `where` condition works with `read()`, `update()`, and `delete()`.
For a 64-bit integer such as `ts`, use a `bigint` in an object filter or
write the digits directly in SQL. Both forms keep the full value.

```js
await second.read({ where: { column: 'ts', op: 'eq', value: 9007199254740993n } });
await second.read({ where: 'ts = 9007199254740993' });
```

Filters also keep microsecond boundaries on `s.timestampMillis()` and
`s.timestampNtzMillis()` columns. A row stored at `0` microseconds matches
`at < timestamp '1970-01-01 00:00:00.000001'`. An equality filter for that
timestamp leaves the row untouched.

To compare snapshots, add this line after the final read. The first
handle still returns the original fare. Including `city` in the predicate
also identifies the partition to read.

```js
console.log(await first.read({ columns: ['fare'], where: "city = 'hanoi'" }));
// [{ fare: 4.5 }]
```

## What you can do

- Create and open copy-on-write and merge-on-read tables, and `append`,
  `upsert`, `update`, `delete`, or `overwrite` rows.
- Read with column selection and SQL filters that skip partitions, files, and
  row groups, as rows or as column vectors.
- Look rows up by key, travel back in time, read what changed since a commit,
  and follow each insert, update, and delete with the row before and after.
- Compact, cluster, clean, savepoint, and restore tables.
- Build record, secondary, expression, column statistics, and Bloom filter
  indexes, or spread rows over buckets.
- Add, drop, rename, move, and widen columns.
- Write from several processes at once, next to Spark and hudi-rs.
- Keep tables on disk, in S3, R2, Google Cloud Storage, or Azure Blob Storage,
  and read them over HTTP. The `hudi-typescript/browser` entry reads tables in
  browsers and edge workers.
- Use any `hoodie.*` setting by its own name as an option.
- Inspect a table with `npx hudi inspect ./trips`.

It reads tables of Hudi 0.11 up to 1.2 (table versions 3 to 9) and writes
versions 9 and 8, for Hudi 1.0 and later.

For tables with Lance base files, install `lance-typescript` alongside
`hudi-typescript`. Open the Hudi table root with `openTable()` and use
`read()` as above. Hudi selects the files for the requested snapshot and
loads the Lance reader on demand.

## Handle errors

Import `HudiError` and `isHudiError` from `hudi-typescript` or
`hudi-typescript/errors`. Use `isHudiError(error, 'COMMIT_CONFLICT')` to
narrow a caught value and its `code` in TypeScript. The guard checks the error
class and the exact code.

## Documentation

- [Usage guide](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/docs/guide.md):
  create, read, change, and maintain tables, storage, indexes, and work with
  other engines.
- [Parity tests](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/parity/README.md):
  compare results with Spark and hudi-rs, and measure speed.
- [Features](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/FEATURES.md)

## Development

Run the build and the tests from the repository root:

```sh
npm ci
npm test
```

### Check floating-point file bounds

Use the column range fixture when comparing files from different writers. It
checks the upper bound for floating-point values and covers the convention
used by hudi-rs.

```sh
npm run build
node --test test/column-range.test.mjs
```

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript) — Delta Lake tables.
- [lance-typescript](https://www.npmjs.com/package/lance-typescript) — Lance datasets.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript) — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type) — Avro files and serialization.

## License

[Apache License 2.0](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/LICENSE)
