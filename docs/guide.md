# Usage guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use this guide to create, read, change, and maintain Apache Hudi tables with
`hudi-typescript`. Start with the [README](../README.md) for installation and a
short example.

- [Create and open a table](#create-and-open-a-table)
- [Read rows](#read-rows)
- [Apache Arrow record batches](#apache-arrow-record-batches)
- [Write rows](#write-rows)
- [Keys, ordering, and merging](#keys-ordering-and-merging)
- [Partitions](#partitions)
- [Time travel, incremental reads, and changes](#time-travel-incremental-reads-and-changes)
- [Indexes](#indexes)
- [Change columns](#change-columns)
- [Keep a table in shape](#keep-a-table-in-shape)
- [Several writers](#several-writers)
- [Work with Spark and hudi-rs](#work-with-spark-and-hudi-rs)
- [Storage](#storage)
- [Browsers and edge workers](#browsers-and-edge-workers)
- [Column types](#column-types)
- [Errors](#errors)
- [Command line](#command-line)
- [Speed](#speed)

## Create and open a table

A schema lists the columns and their types. Columns are required until
`.nullable()` is added.

```ts
import { createTable, openTable, s } from 'hudi-typescript';

const schema = s.struct({
  id: s.string(),
  city: s.string(),
  rider: s.string().nullable(),
  fare: s.double(),
  ts: s.long(),
});

const empty = await createTable('./trips', schema, {
  type: 'merge-on-read',
  recordKey: 'id',
  partitionBy: 'city',
  orderingFields: 'ts',
});

const opened = await openTable('./trips', { schema });
```

`openTable()` finds everything in the table folder. Pass a schema to get typed
rows; it is checked against the table.

| Option of `createTable` | Meaning |
| --- | --- |
| `type` | `copy-on-write`, the default, rewrites files on updates and gives the fastest reads. `merge-on-read` writes updates to log files and gives the fastest updates. |
| `recordKey` | The columns that identify a row. |
| `partitionBy` | The columns that decide about a row's folder. |
| `orderingFields` | Of two rows with one key, the one with the higher values here wins. By default the later write wins. |
| `recordIndex` | Keeps an index from each key to its file, for fast updates and lookups in big tables. |
| `changeDataCapture` | Keeps the rows before and after each change, for fast `changes()`. |
| `uniqueKeys` | Says that each key has one row, so that filters on keys go through the indexes. |
| `hiveStylePartitioning` | Adds the field name, turning `paris` into `city=paris`. |
| `tableVersion` | `9`, the default, for Hudi 1.1 and later, or `8` for Hudi 1.0. |

Any Hudi setting goes in by its own name. Settings in `createTable()` and
`openTable()` hold for all writes through the object, and those of a single
write hold for that write:

```ts
const trips = await opened.append([{ id: 'a', city: 'hanoi', fare: 4.5, ts: 1 }], {
  'hoodie.parquet.compression.codec': 'snappy',
});
```

`inferSchema(rows)` derives a schema from sample rows:

```ts
import { inferSchema } from 'hudi-typescript';

const events = [{ id: 1, label: 'opened' }, { id: 2, label: null }];
const table = await createTable('./events', inferSchema(events), { recordKey: 'id' });
await table.append(events);
```

A table object stands for one point of the timeline and keeps returning the
same rows. Writes go to the newest state of the table and return a new object.
`latest()` returns one with the commits that others made.

## Read rows

```ts
const rows = await trips.read({
  columns: ['id', 'fare'],
  where: "city = 'hanoi' and fare > 4",
  limit: 100,
});

for await (const row of trips.scan({ columns: ['id'] })) {
  console.log(row.id);
}
```

`read()` returns an array, and `scan()` streams rows while it holds a few of
them in memory.

You can reuse a filter or column list across concurrent reads. `read()` and
`readColumnar()` capture the selection when called. `scan()`, `scanColumnar()`
and `changes()` capture their options on the first `next()`. The original
`AbortSignal` stays active throughout the read. `getAll()` captures each key
as the iterator yields it, so a generator can reuse one key object.

A filter has one of three forms. The first two also skip partitions, files, and
row groups outside the filter’s range.

```ts
// SQL
await trips.read({ where: "city in ('hanoi', 'paris') and rider is not null" });

// An object
await trips.read({
  where: {
    op: 'and',
    predicates: [
      { op: 'gte', column: 'fare', value: 4 },
      { op: 'starts-with', column: 'id', value: 'a' },
    ],
  },
});

// A function of the row
await trips.read({ where: (row) => row.fare * 2 > 9 });
```

SQL filters take `=`, `<>`, `<`, `<=`, `>`, `>=`, `in`, `between`, `like`,
`is null`, `and`, `or`, `not`, and these functions, which work as in Spark:
`lower`, `upper`, `length`, `trim`, `ltrim`, `rtrim`, `substring`,
`regexp_extract`, `regexp_replace`, `year`, `month`, `day`, `hour`, `date_add`,
`date_sub`, `to_date`, `to_timestamp`, `unix_timestamp`, `from_unixtime`, and
`date_format`.

In an object filter, `in` and `not-in` treat `null`, `undefined` and empty array
slots as SQL `NULL`. For example, `{ column: 'fare', op: 'not-in', values: [4, null] }`
returns an empty result. The same rule applies to `update()` and `delete()`.

On a Copy-on-Write table, `await trips.planBaseFiles()` lists the live files
at `trips.instant`, sorted by table-relative path. Each entry includes the
partition, file ID, write instant and size in bytes. Use
`await (await trips.latest()).planBaseFiles()` to plan the newest snapshot.
Keep the source files available until downstream readers finish. On a
Merge-on-Read table, use `scan()` to apply the log records.

Column vectors are the fastest way to read. Columns with a value in every row can be typed
arrays:

```ts
const batch = await trips.readColumnar({ columns: ['fare', 'ts'] });
console.log(batch.rowCount, batch.columns.fare);

for await (const { rowCount, columns } of trips.scanColumnar({ batchSize: 8192 })) {
  console.log(rowCount, columns.id);
}
```

Look rows up by key with `get()` and `getAll()`:

```ts
const trip = await trips.get('a');
const some = await trips.getAll(['a', 'b'], { columns: ['id', 'fare'] });
```

When keys are unique per partition, `getAll()` and `delete()` accept a mix of
keys and objects with all partition columns. For example,
`[{ id: 'a', city: 'paris' }, 'b']` matches `a` only in Paris and `b` in
every partition. A table-wide index looks up both keys across the table.

`mode: 'read-optimized'` reads the base files of a merge-on-read table, which
is the state of the last compaction. `columns` can also name Hudi's own
columns, such as `_hoodie_commit_time`.

## Apache Arrow record batches

Install `arrow-typescript` alongside `hudi-typescript` for the optional
`hudi-typescript/arrow` entry. Use `scanArrow()` with a Node.js or browser
table to read the same snapshot, projections and filters as `scanColumnar()`.
The scan preserves row order and builds each batch directly from columns.

```ts
import { openTable } from 'hudi-typescript';
import { arrowSchema, scanArrow } from 'hudi-typescript/arrow';

const trips = await openTable('./trips');
const options = {
  columns: ['id', 'fare', 'ts', '_hoodie_commit_time'],
  where: 'fare < 10',
  batchSize: 8192,
};
for await (const batch of scanArrow(trips, options)) {
  console.log(batch.numRows, batch.getChild('ts')?.get(0));
}
```

To save a single Arrow IPC stream, pass the schema and scan to
`writeIPCStream`. The schema is available even for an empty
result. The pipeline waits for the destination before requesting more data.

```ts
import { createWriteStream } from 'node:fs';
import { pipeline } from 'node:stream/promises';
import { writeIPCStream } from 'arrow-typescript';

const layout = arrowSchema(trips, options);
const stream = writeIPCStream(layout, scanArrow(trips, options));
await pipeline(stream, createWriteStream('trips.arrows'));
```

Use `await trips.asOf(instant)` as the table for a historical snapshot.
`since` and `until` select a range of commits. A batch has at most
`batchSize` rows (65,536 by default). Pass `signal` to cancel a scan or
break out of the loop to close it early. With `columns: []`, each batch
still carries the number of matching rows.

| Hudi column | Arrow representation |
| --- | --- |
| Boolean, int, long, float, double | `bool`, `int32`, `int64`, `float32`, `float64`. Longs read as exact `bigint` values. |
| String, UUID, enum, Hudi metadata | UTF-8 |
| Date, time, timestamp | Days since 1970, time of day, or timestamps in the declared unit. Instants use UTC and local timestamps keep their wall time. |
| Decimal | Unscaled integer with the column's precision and scale |
| Binary, fixed | Binary, fixed-size binary |
| Vector | Fixed-size list with float32, float64 or int8 elements |
| Array, map, struct | List, string-keyed map, struct with the declared child types |

Field nullability follows the Hudi schema. Column comments appear in the
`hudi.doc` field metadata. Use a row read for variants and blobs, or project
the other columns into Arrow. Selecting a variant or blob for an Arrow scan
raises `UNSUPPORTED_FEATURE` with its field path.

## Write rows

```ts
const added = await trips.append([
  { id: 'b', city: 'paris', fare: 12, ts: 1 },
  { id: 'c', city: 'paris', rider: 'lan', fare: 7, ts: 1 },
]);

const merged = await added.upsert([{ id: 'b', city: 'paris', fare: 13, ts: 2 }]);

const raised = await merged.update({
  where: "city = 'paris'",
  values: (row) => ({ fare: row.fare + 1, ts: row.ts + 1n }),
});

const fewer = await raised.delete({ where: 'fare < 5' });
const without = await fewer.delete({ keys: ['c'] });
```

- `append()` adds rows as they come, and is the fastest write.
  `duplicates: 'drop'` leaves out rows whose key is in the table, and
  `duplicates: 'fail'` throws an error for them.
- `upsert()` adds rows, and replaces those with the same key. With
  `deleteWhen`, rows of the batch can take the row with their key away.
- `update()` changes columns of the rows that match, and `delete()` removes
  rows by filter or by key.
- `overwrite()` replaces the table, or with `partitions: 'written'` the
  partitions that the new rows belong to. `deletePartitions()` removes whole
  partitions.

Rows come from an array, an iterable, or an async iterable, so `append()` takes
streams of any length:

```ts
async function* incoming() {
  for (let i = 0; i < 1000; i++) {
    yield { id: `s-${i}`, city: 'oslo', fare: i / 10, ts: i };
  }
}

const streamed = await without.append(incoming());
```

Use synchronous callbacks for row operations. Return `true` or `false` from
`where` and `deleteWhen`. A `values` callback returns an object with the
columns to change. Filters and updates each receive a fresh copy of the row,
so an update applies only the fields you return.

When a merge-on-read update or delete switches from a log append to a
file rewrite, the writer reuses the `where` and `values` results it
already computed. A commit conflict can still retry the write and run the
callbacks again on the latest rows.

You can reuse a byte buffer in a row stream. The writer copies binary,
fixed-width and inline blob values before asking for the next row.
`update()` and `delete()` capture object filters and update values when you
call them, including bytes from shared buffers. You can reuse the same
object as you iterate over keys or partitions. Each call to `delete()`,
`deletePartitions()`, `compact()` or `cluster()` copies each selection before
requesting the next one.

Each write is one commit, which readers see as a whole. A write that ends
midway leaves the table as it was, and the next write removes its files.

`metadata` keeps texts with the commit, such as the offsets that a stream has
reached. `history()` returns them:

```ts
await streamed.append([{ id: 'z', city: 'oslo', fare: 3, ts: 9 }], {
  metadata: { 'my-stream.offset': '1000' },
});
const [last] = await (await streamed.latest()).history({ limit: 1 });
console.log(last?.operation, last?.rowsInserted, last?.extraMetadata['my-stream.offset']);
```

## Keys, ordering, and merging

`recordKey` takes one column or several. `orderingFields` decides which of two
rows with one key stays, so that a late row with an older `ts` leaves the newer
one in place.

On merge-on-read tables, ordered deletes use a base file rewrite for
millisecond timestamps and for decimals outside the `decimal(30, 15)` range
of Hudi's delete blocks. This keeps the comparison exact across readers.
The rewritten rows are visible to read-optimized scans immediately.

Hudi's own ways to merge rows go in as settings: `hoodie.record.merge.mode`
with `COMMIT_TIME_ORDERING` or `EVENT_TIME_ORDERING`, partial updates with
`hoodie.table.partial.update.mode`, and the known payload classes in
`hoodie.compaction.payload.class`.

A merge function of your own gets the older and the newer row, where
`undefined` stands for a delete. You can return just the data columns. Hudi
keeps the newer row's meta columns, including its record key and commit time.
If the function keeps a row after a logged delete, Hudi uses the older row's
meta columns. Pass the same function to every reader of the table.

```ts
const totals = await createTable('./totals', s.struct({ id: s.string(), clicks: s.long() }), {
  recordKey: 'id',
  merge: (older, newer) => older && newer
    ? { id: newer.id, clicks: older.clicks + newer.clicks }
    : newer,
});
const once = await totals.upsert([{ id: 'home', clicks: 2 }]);
const twice = await once.upsert([{ id: 'home', clicks: 3 }]);
console.log(await twice.get('home')); // { id: 'home', clicks: 5n }
```

## Partitions

`partitionBy` takes one column or several, and folders are named after their
values. Hudi's key generators go in by their class, such as folders by day from
a timestamp:

```ts
const daily = await createTable('./daily', s.struct({ id: s.string(), at: s.long() }), {
  recordKey: 'id',
  partitionBy: 'at',
  'hoodie.table.keygenerator.class': 'org.apache.hudi.keygen.TimestampBasedKeyGenerator',
  'hoodie.keygen.timebased.timestamp.type': 'EPOCHMILLISECONDS',
  'hoodie.keygen.timebased.output.dateformat': 'yyyy/MM/dd',
});
```

Partitions are given as folder names or as objects with the partition columns:

```ts
const now = await (await openTable('./trips')).deletePartitions([{ city: 'oslo' }]);
```

## Time travel, incremental reads, and changes

`asOf()` returns the table as it was. It takes an instant of the timeline, a
date, an ISO string, or a `Date`:

```ts
const commits = await now.history();
const before = await now.asOf(commits[1]!.instant);
console.log((await before.read()).length);
```

`since` reads the rows that later commits wrote. For a time range, use
completion times for table versions 8 and 9 and requested instants for
earlier versions. The range includes `until` and begins just after `since`.

```ts
const start = commits[2]!;
const fresh = await now.read({ since: now.tableVersion >= 8 ? start.completionTime : start.instant });
```

`changes()` returns what commits did to each row:

```ts
for await (const { op, before, after, completionTime } of now.changes({ since: 'earliest' })) {
  console.log(op, before, after, completionTime);
}
```

If rows share a key, deleting one still produces a delete event. A move between
partitions produces a delete followed by an insert. When `changes()` compares
files, it uses the commit sequence numbers to identify rows that stayed the
same. When you omit meta columns it compares the full values, even if you select
only a few columns.

If several rows with one key change in the same file group, the reader pairs
the remaining rows in file order. For exact before and after pairs in an
ambiguous rewrite, enable `changeDataCapture` before writing and select only
data columns so the reader can use the logged pairs.

### Resume between commits

Use `changePage` for a restartable consumer. Each page covers up to
`maxCommits` whole commits in requested instant order, including services
such as compaction. This keeps a partition move together and distinguishes
commits with the same completion time.

```ts
const page = await now.changePage({ maxCommits: 10, columns: ['id', 'city'] });
for await (const change of page.changes) {
  console.log(change.instant, change.op, change.before, change.after);
}
const saved = JSON.stringify(page.cursor);
const next = await (await now.latest()).changePage({ after: JSON.parse(saved) });
console.log(next.commits.map(commit => commit.instant));
```

Save the cursor with the destination writes after the whole page succeeds,
including a page with zero row changes. `hasMore` describes the table handle
used for this call. The default page covers up to 100 commits. Use the same
table and projection for subsequent pages and retain the source files during
replay. An earlier pending data write pauses progress until it resolves.

For a snapshot bootstrap, get `changePage({ after: 'latest' })` and
`scan()` from the same handle. Save that cursor with the snapshot rows.
A fresh handle can then read the changes that followed.

`history()` lists active commits, compactions, cleans, and other actions,
newest first. Use `history({ archived: true })` for the full history. When
`hoodie.archive.beyond.savepoint` is enabled, a saved commit can be older
than some archived commits. History and change pages keep them in requested
instant order, even after the savepoint is removed.

Cleaning decides how far back a table can be read: by default, the files of the
last 10 commits stay. Raise `hoodie.clean.commits.retained`, or keep a commit
with a [savepoint](#keep-a-table-in-shape).

## Indexes

Every table keeps an index of its files and the lowest and highest value of the
first 32 columns in each. More indexes make lookups and filters faster, and all
later writes keep them up to date:

```ts
let indexed = await now.createIndex({ type: 'record' });
indexed = await indexed.createIndex({ type: 'secondary', column: 'rider' });
indexed = await indexed.createIndex({ type: 'expression', column: 'city', function: 'upper' });
console.log(await indexed.indexes());

await indexed.read({ where: "upper(city) = 'PARIS'" });
indexed = await indexed.dropIndex('rider');
```

| `type` | What it finds |
| --- | --- |
| `record` | The file of a key, for `upsert`, `delete`, and `get` in big tables. `scope: 'partition'` keeps keys per partition. |
| `secondary` | The files of a value in another column. It goes along with a record index. |
| `expression` | The files that can hold a result of a function, by range or with `using: 'bloom'`. |
| `column-stats` | The files that can match a filter, by the range of each column. |
| `bloom` | The files that can hold a key, by their Bloom filters. |

Open or create the table with `uniqueKeys: true` when each key has one row, as
in tables that are filled by `upsert`. Filters on key columns, and on columns
with a secondary index, then read only the files that the index names.

A bucket index spreads the rows of each partition over a fixed number of files,
by a hash of the key. When an update moves rows between partitions, the
writer adds them to their destination buckets in the same commit.

```ts
const buckets = await createTable('./buckets', schema, {
  recordKey: 'id',
  'hoodie.index.type': 'BUCKET',
  'hoodie.bucket.index.num.buckets': 16,
});
```

## Change columns

```ts
let changed = await indexed.addColumns({
  tip: s.double().nullable(),
  tags: s.array(s.string()).nullable(),
}, { position: { after: 'fare' } });

const renamed = await changed.renameColumn('tip', 'gratuity');
const described = await renamed.changeColumn('gratuity', { doc: 'Paid on top of the fare' });
const smaller = await described.dropColumn('tags');
```

- `addColumns()` adds nullable columns. A name such as `address.zip` adds one
  to a struct.
- `changeColumn()` widens a type (`int` to `long`, `float` to `double`, a
  decimal to more digits), lets a column hold null, moves it, or describes it.
- `renameColumn()` and `dropColumn()` leave all files as they are.

Rows of older files are converted while they are read.

## Keep a table in shape

Writes do the upkeep that Hudi does by default: they remove files that the last
10 commits have replaced, and move old commits to the archive. Compaction and
clustering run when you call them, or on their own with settings:

```ts
const tidy = await openTable('./trips', {
  'hoodie.compact.inline': true,
  'hoodie.compact.inline.max.delta.commits': 5,
  'hoodie.clustering.inline': true,
  'hoodie.clustering.inline.max.commits': 4,
});

let kept = await tidy.compact();
kept = await kept.cluster({ by: ['city', 'fare'], layout: 'z-order' });
kept = await kept.clean({ retainCommits: 5 });
```

- `compact()` merges the log files of a merge-on-read table into base files,
  which makes reads faster.
- `cluster()` joins small files, and sorts rows by the columns that filters
  use: `linear`, `z-order`, or `hilbert`.
- `clean()` removes older files by commits, hours, or versions.

A savepoint keeps the files of a commit until it is deleted. `restore()` takes
the table back to an instant and removes every later commit. When you pass a
`Date` to `savepoint()`, `restore()` or `deleteSavepoint()`, each operation
uses the time the date held at the start of the call.

```ts
const saved = await kept.savepoint({ comment: 'before the import' });
const [point] = await saved.savepoints();
const imported = await saved.append([{ id: 'x', city: 'hanoi', fare: 1, ts: 1 }]);
const back = await imported.restore(point!.instant);
const open = await back.deleteSavepoint(point!.instant);
```

Readers of this package see the restored state as soon as a restore starts to
work. Run it again if its process ended midway; it goes on from there.

## Several writers

Writers in any number of processes can commit to one table. A lock file in the
table keeps commits apart, and a write whose rows were changed by another
commit in the meantime runs again on the new state, up to
`hoodie.write.num.retries.on.conflict.failures` times (9 by default).

`hoodie.write.lock.provider` chooses the lock: `StorageBasedLockProvider`, the
default, `FileSystemBasedLockProvider`, or `InProcessLockProvider` for writers
of one process. The `lock` option takes a provider of your own, such as one on
top of a database:

```ts
import type { HudiLockProvider } from 'hudi-typescript';

declare const locks: { take(name: string): Promise<{ valid(): boolean; free(): Promise<void> }> };

const lock: HudiLockProvider = {
  async acquire({ location }) {
    const held = await locks.take(location);
    return { isHeld: () => held.valid(), release: () => held.free() };
  },
};
const shared = await openTable('./trips', { lock });
```

## Work with Spark and hudi-rs

Tables are shared in both directions: this package opens what Spark, Flink, and
hudi-rs write, and they open what it writes.

- **Table version.** Hudi 1.1 and later use version 9. Create tables with
  `tableVersion: 8` to share them with Hudi 1.0.
- **Several engines write.** Give all of them the same lock provider, and run
  Spark with `hoodie.write.concurrency.mode=optimistic_concurrency_control`.
- **Changed columns.** Spark reads renamed, dropped, and widened columns with
  `hoodie.schema.on.read.enable=true`. Give a column that comes back after a
  drop a new name.
- **Bootstrapped tables** read their data from the files that they were made
  from. Pass `bootstrapSource` when those have moved, or live in another
  storage.
- **Indexes for hudi-rs.** hudi-rs writes to tables with the `record` index of
  scope `table` and with column statistics. Create secondary, Bloom filter, and
  bucket indexes for tables that Spark and this package write.

## Storage

A path or `file:` URL opens a local table. Each cloud has an entry of its own,
which loads the SDK that you install next to this package:

| Storage | Entry | Install |
| --- | --- | --- |
| Amazon S3 and compatible services | `hudi-typescript/s3` | `@aws-sdk/client-s3` |
| Cloudflare R2 over S3 | `hudi-typescript/r2` | `@aws-sdk/client-s3` |
| Cloudflare R2 in a Worker | `hudi-typescript/browser` | An R2 bucket binding |
| Google Cloud Storage | `hudi-typescript/gcs` | `@google-cloud/storage` |
| Azure Blob Storage, Data Lake Storage Gen2 | `hudi-typescript/azure` | `@azure/storage-blob` |

```ts
import { S3Storage } from 'hudi-typescript/s3';
import { R2Storage } from 'hudi-typescript/r2';
import { GcsStorage } from 'hudi-typescript/gcs';
import { AzureStorage } from 'hudi-typescript/azure';

const s3 = new S3Storage('s3://bucket/trips', { region: 'eu-west-1' });
const minio = new S3Storage('s3://bucket/trips', { endpoint: 'http://localhost:9000', forcePathStyle: true });
const r2 = new R2Storage('r2://bucket/trips', { accountId: '…', accessKeyId: '…', secretAccessKey: '…' });
const gcs = new GcsStorage('gs://bucket/trips');
const azure = new AzureStorage({ connectionString: '…', container: 'tables', prefix: 'trips' });

const remote = await openTable(s3);
```

Commits rely on the conditional writes of each storage. An S3-compatible
service is asked for them once before the first commit, which leaves an empty
object in the table's `.hoodie/.aux` folder.

Credentials come from the environment, as each SDK finds them. Pass `client` to
use a client of your own; create a Google Cloud client with
`retryOptions: { autoRetry: false }`, since the storage repeats requests itself.

A request that meets a busy service, a lost connection, or silence is sent
again, up to `maxAttempts` times (6). `requestTimeout` sets the milliseconds
after which a silent request counts as lost: a minute by default, and a second
more for each 100 kB.

`HttpStorage` reads tables behind a web server, with a `list` callback that
says which files a folder has. `MemoryStorage` holds a table in memory and
copies the byte range supplied for each file. You can reuse a Node.js
`Buffer` after writing it and edit the bytes returned by a read. The stored
version keeps its original contents. Any object with the methods of the
`HudiStorage` interface is a storage.

## Browsers and edge workers

`hudi-typescript/browser` has everything for reading:

```ts
import { HttpStorage, openTable as openRemote } from 'hudi-typescript/browser';

const response = await fetch('https://example.com/trips-index.json');
const index = await response.json() as Record<string, { name: string; directory: boolean; size: number }[]>;

const published = await openRemote(new HttpStorage('https://example.com/trips', {
  list: async (directory) => index[directory] ?? [],
}));
console.log(await published.read({ limit: 10 }));
```

In a Cloudflare Worker, use the native bucket binding directly. Bind the R2
bucket as `TABLES` and point `prefix` at the table folder.

```ts
import { openTable, R2BindingStorage, type R2BucketBinding } from 'hudi-typescript/browser';

export async function readTrips(env: { TABLES: R2BucketBinding }) {
  const table = await openTable(new R2BindingStorage({ binding: env.TABLES, prefix: 'trips' }));
  return table.read({ limit: 10 });
}
```

## Column types

| Builder | Values in rows | Also taken by writes |
| --- | --- | --- |
| `s.string()`, `s.uuid()` | `string` | |
| `s.boolean()` | `boolean` | |
| `s.integer()`, `s.float()`, `s.double()` | `number` | |
| `s.long()` | `bigint` | `number` |
| `s.decimal(precision, scale)` | `string`, such as `'12.50'` | `number`, `bigint` |
| `s.date()` | `'YYYY-MM-DD'` | `Date` |
| `s.timestamp()`, `s.timestampMillis()` | `bigint`, microseconds since 1970 | `Date`, ISO `string` |
| `s.timestampNtz()`, `s.timestampNtzMillis()` | `bigint`, microseconds since 1970 | `string` |
| `s.time()` | `bigint`, microseconds since midnight | `string` |
| `s.binary()`, `s.fixed(size)` | `Uint8Array` | |
| `s.array(element)` | `Array` | |
| `s.map(value)` | `Map` with `string` keys | object |
| `s.struct(fields)` | object | |
| `s.variant()` | any JSON-like value | |
| `s.vector(dimension, element?)` | `Float32Array`, `Float64Array`, or `Int8Array` | array of `number` |
| `s.blob()` | `{ data, reference }` | `Uint8Array` |

`.nullable()` lets a column hold null, and lets rows leave it out.
`.doc('…')` adds a comment.

Base files in the Lance format are read with the `lance-typescript` package
installed.

## Errors

Every error is a `HudiError` with a `code`:

```ts
import { getHudiErrorCode } from 'hudi-typescript';

try {
  await openTable('./nowhere');
} catch (error) {
  console.log(getHudiErrorCode(error)); // TABLE_NOT_FOUND
}
```

| Code | Meaning |
| --- | --- |
| `TABLE_NOT_FOUND`, `TABLE_ALREADY_EXISTS` | What the location holds. |
| `INVALID_ARGUMENT` | An option, row, or filter to correct. |
| `INVALID_OPERATION` | Something that this table's settings or state rule out; the message says what to do first. |
| `COMMIT_CONFLICT` | Other writers kept changing the same files. Run the write again. |
| `LOCK_TIMEOUT` | Another writer held the lock for the whole waiting time. |
| `SNAPSHOT_UNAVAILABLE` | Cleaning removed the files of that point in time. `latest()` gives the newest state. |
| `FILE_NOT_FOUND`, `CORRUPT_DATA`, `IO_FAILURE` | What the storage returned. |
| `UNSUPPORTED_FEATURE` | A feature or table version for another engine. |

All calls take an `AbortSignal` as `signal`, and reads and writes report how
far they are to `onProgress`. When you abort a `scan`, `scanColumnar` or
`changes` iterator between results, the next read rejects with the signal's
reason, even when the next result is already in memory.

## Command line

```sh
npx hudi inspect ./trips
npx hudi read ./trips --columns id,fare --where "fare > 10" --limit 20
```

`inspect` prints the schema, indexes, savepoints, and latest commits as JSON.
`read` prints one JSON object per row, and takes `--as-of` and `--since`.

## Speed

Milliseconds for a table of 1,000,000 rows and 9 columns on a local disk, with
4 cores at 2.3 GHz, Node.js 22, and hudi-rs 0.7 on the same machine and rows.
Each number is the median of three runs:

| | copy-on-write | hudi-rs | merge-on-read | hudi-rs |
| --- | ---: | ---: | ---: | ---: |
| Append all rows | 2,417 | 510 | 2,325 | 516 |
| Read all rows as objects | 836 | 1,268 | 763 | 1,341 |
| Read all rows as columns | 408 | 93 | 397 | 89 |
| Read 2 of 9 columns | 62 | 13 | 50 | 14 |
| Read 1 row in 1,000 by a filter | 58 | 11 | 50 | 10 |
| Upsert 10% of the rows | 3,378 | 1,140 | 1,000 | 813 |
| Read all rows as columns after it | 405 | 89 | 976 | 143 |
| Delete 1% of the rows by key | 547 | 351 | 116 | 235 |
| Compact after these upserts | | | 2,684 | 429 |

This package takes and returns JavaScript objects, and hudi-rs takes Arrow
batches, whose rows count as objects once they are Python dictionaries.
`node parity/speed.mjs` repeats the measurement on your machine.

Some choices make a table faster:

- `merge-on-read` for many small updates, with `compact()` at a quiet time.
- `columns` and `where` in each read, and `scanColumnar()` for calculations.
- `partitionBy` for a column that most filters use, and `cluster({ by })` for
  the next one.
- `createIndex({ type: 'record' })` for upserts, deletes, and lookups by key in
  tables with many files.
