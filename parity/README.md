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

| Script | What it does |
| --- | --- |
| `node parity/tables.mjs` | Reads each table that Hudi and hudi-rs ship as test data, and compares the rows with those that Spark reads. |
| `node parity/histories.mjs` | Makes tables with random settings and lets this package, Spark, and hudi-rs change them in turn. After each step it compares the rows with a plain list, reads the table in the other engines, and checks the metadata table. At the end it goes back to each state and replays all changes. |
| `node parity/histories.mjs --repeats` | The same with many rows per key, written by this package and read by all. |
| `node parity/kills.mjs` | Stops a writer after each single change to the storage. The table must read as before or as after the write, and the next writer must go on and clean up. `--spark 20` also hands every 20th table to Spark. |
| `node parity/writers.mjs` | Lets several processes write to one table, kills them at random moments, and accounts for every write. |
| `python -I parity/functions.py` | Prints what Spark makes of many values with each function of filters and expression indexes. The unit tests replay it from `test/fixtures/functions.json`. |
| `node parity/speed.mjs` | Times this package and hudi-rs on the same rows. |

`histories.mjs` and `kills.mjs` take `--from` and `--to`, the first and the
last seed. A seed gives the same settings and steps each time, so a failure can
be run again.

## Results

