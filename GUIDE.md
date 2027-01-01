# Hudi filters, snapshots and table workflows

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

- [Filter by an exact value](#filter-by-an-exact-value)
- [Choose a composite record key](#choose-a-composite-record-key)
- [What you can do](#what-you-can-do)
- [Handle errors](#handle-errors)
- [Documentation](#documentation)
- [Development](#development)

The installed command is `hudi`. Its aliases are `hudi-ts` and `hudi-typescript`.

`createTable()` creates the table folder. `upsert()` adds rows and replaces
those with the same key, then returns a handle to the table as it is after the
commit. `read()` returns rows, typed by the schema.

Use well-formed Unicode for text columns and map keys. Hudi preserves distinct
spellings such as `é` and `e\u0301` and validates surrogate pairs before publishing a commit.

## Filter by an exact value

Continue the [trips example](README.md#quick-start). The same `where` condition works with `read()`, `update()`, and `delete()`.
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

## Choose a composite record key

Use `recordKey: ['tenant', 'id']` when each pair has one interpretation in
Hudi's `tenant:east,id:7` format. Commas and colons work in ordinary text.
Hudi uses `__null__` for a null part and `__empty__` for an empty part.

Writes, key lookups and deletes by key check that each pair is unambiguous.
For example, both `['east,id:42', '7']` and `['east', '42,id:7']` would
produce `tenant:east,id:42,id:7`. These inputs and literal marker strings
in composite keys return `INVALID_ARGUMENT`.

For arbitrary text, add a single string column such as
`key: JSON.stringify([tenant, id])` and choose `recordKey: 'key'` when creating
the table. Use the same encoding for every writer and lookup. Keep the
original columns for filters.

## Compare snapshots

Add this line after the final read in the [trips example](README.md#quick-start). The first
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
