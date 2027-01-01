# Hudi TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

- Create, open, read, and write copy-on-write and merge-on-read tables of
  Apache Hudi: `append`, `upsert`, `update`, `delete`, `overwrite`, and
  `deletePartitions`.
- Read table versions 3 to 9, and write versions 9 and 8.
- Read with column selection and SQL filters, as rows or as column vectors, and
  look rows up by key.
- Stream [Apache Arrow record batches](docs/guide.md#apache-arrow-record-batches)
  from a snapshot or a range of commits, with exact `int64` keys and fixed-size vectors.
- Travel in time, read commits since a point in time, and follow changes with
  the row before and after. [Page through whole commits](docs/guide.md#resume-between-commits) with a saved cursor.
- Compact, cluster, clean, savepoint, restore, and archive, by call or on their
  own after a write.
- Build record, secondary, expression, column statistics, and Bloom filter
  indexes, and spread rows over buckets.
- Add, drop, rename, move, and widen columns.
- Write from several processes with locks and conflict checks.
- Store tables on disk, in S3, R2, Google Cloud Storage, and Azure Blob
  Storage, read them over HTTP, and read them in browsers.
- Read tables with Parquet, HFile, and Lance base files, and bootstrapped tables.
- Inspect and read tables from the command line.
