# Parity tests

These scripts compare `hudi-typescript` with Spark and hudi-rs on real tables,
stop writers at every point of a write, and measure speed. They run by hand,
as Spark takes a few minutes and some gigabytes.

## Set up

You need Node.js 22.15 or later, Python 3, Java 17, and git. From the
repository root:

```sh
npm ci
npm run build
sh parity/setup.sh
```

This puts pyspark 3.5.8, the Hudi 1.2.1 bundle for Spark, hudi-rs, and the
test tables of both projects into `parity/.work`. Set `PARITY_WORK` for another
folder, and `MAVEN_MIRROR` for another source of the bundle.

## What each script checks

To time `getAll()` and `IN` filters on an in-memory table, run
`node parity/filter-speed.mjs` after `npm run build`. Add `--type merge-on-read`
to include log updates. This benchmark checks the returned rows on every run
and runs entirely in Node.js.

Run `node parity/change-page-speed.mjs` to measure planning 100 pages of 100
commits on a single open timeline. It checks every returned instant with
all commits active and with 9,970 in the archive. It excludes storage I/O
and row decoding.

| Script | What it does |
| --- | --- |
| `node parity/tables.mjs` | Reads each table that Hudi and hudi-rs ship as test data, and compares the rows with those that Spark reads. |
| `node parity/tables.mjs --times` | The same for earlier states and for ranges of commits. |
| `node parity/tables.mjs --filters` | Reads each of these tables with random filters, and compares the rows with those that the script picks from a full read. `--seed 1` makes other filters. |
| `node parity/histories.mjs` | Makes tables with random settings and lets this package, Spark, and hudi-rs change them in turn. After each step it compares the rows with a plain list, reads the table in the other engines, and checks the metadata table. At the end it goes back to each state and replays all changes. |
| `node parity/histories.mjs --repeats` | The same with many rows per key, written by this package and read by all. |
| `node parity/columns.mjs` | Adds, drops, renames, and widens columns with this package and Spark, writes in between, and compares rows and filters. |
| `node parity/plans.mjs` | This package or Spark plans a compaction or a clustering, both write while it waits, and the other one carries it out. Some plans of this package come from a writer that was stopped halfway. |
| `node parity/kills.mjs` | Stops a writer after each single change to the storage. The table must read as before or as after the write, and the next writer must go on and clean up. `--spark 20` also hands every 20th table to Spark. |
| `node parity/writers.mjs` | Lets several processes write to one table, kills them at random moments, and accounts for every write. |
| `python -I parity/functions.py` | Prints what Spark makes of many values with each function of filters and expression indexes. The unit tests replay it from `test/fixtures/functions.json`. |
| `node parity/speed.mjs` | Times this package and hudi-rs on the same rows. |

`histories.mjs`, `columns.mjs`, `plans.mjs`, and `kills.mjs` take `--from` and
`--to`, the first and the last seed. A seed gives the same settings and steps each time, so
a failure can be run again.

## Results

These are the results of 25 December 2026 for version 0.1.0, with Hudi 1.2.1 on
Spark 3.5.8 and hudi-rs 0.7.

- **Shipped tables.** Spark can read 251 of the 257 snapshots and read-optimized
  views, and 245 of them give the same rows here. The other six have a reason:
  one names a file by its full path, two have a timestamp partition whose
  milliseconds only this package returns, and in three the index of a
  bootstrapped table is lost. Spark returns nulls there, and this package an
  error that names the missing files.
- **Time travel and commit ranges.** 894 of 926 reads of the shipped tables
  give the same rows. 18 of the others have one of the reasons above, and 14
  differ on purpose, as described below.
- **Filters.** 84,560 filtered reads of the shipped tables, with the metadata
  table enabled and disabled, return the rows that the script picks from a full read.
- **Histories.** 160 histories shared with Spark and hudi-rs, 50 of them with
  repeated keys, give the same rows everywhere after each step.
- **Changed columns.** 120 histories in which this package and Spark change the
  columns in turn give the same rows and filter results.
- **Plans.** 140 tables have the same rows everywhere. This package carried out
  52 plans of Spark, and Spark 28 of this package, 27 of them begun by a writer
  that was stopped.
- **Kills.** Ten seeds with 8,673 stopped writers leave whole tables, and the
  next writer goes on in each of them. For 152 tables that was Spark.
- **Writers.** 202 processes were killed in the middle of a write. All 3,250
  writes that had returned are there.

These reads differ from Spark on purpose:

- A range of commits that starts in the archive has every row written since.
- Each of several rows with the same key counts as a row of its own.
- A read of a state whose files were cleaned ends with `SNAPSHOT_UNAVAILABLE`,
  where Spark returns the rows that are left.
- `asOf` on a version 6 table with a compaction under way includes the updates
  committed since.
- While a restore is under way, readers already see its target.
