# databricks-questdb: design

Status: implemented in `questdb_to_databricks.py`; see the README for usage. This
document records the design decisions and what was verified on Databricks.

## Goal

Make QuestDB Enterprise cold storage Parquet queryable from Databricks **without
copying or rewriting a single file** (zero-copy), and keep the Databricks tables in
sync with QuestDB as partitions are added, moved, dropped and garbage collected.
This is the Databricks counterpart of
[iceberg-questdb](https://github.com/javier/iceberg-questdb), Python only.

One command, run from cron, syncs every QuestDB table with cold partitions into
Unity Catalog, follows table renames and, on request, drops.

## What was verified on Databricks

All tests ran on a Databricks on AWS serverless SQL warehouse with Unity Catalog,
against QuestDB Enterprise 5.0 and 4.2.1 cold storage in S3, with Databricks
restricted to read-only S3 access.

| Behaviour | Result |
|---|---|
| External `USING PARQUET` table with `TBLPROPERTIES ('partitionMetadataEnabled'='true')` | partitions are catalog metadata; partition values come from the DDL, so any folder layout works |
| Same table **without** that property | every partition command fails (`UC_COMMAND_NOT_SUPPORTED`) and Databricks auto-discovers Hive folders instead |
| `ADD PARTITION ... LOCATION` (several per statement) | works with read-only S3 |
| `DROP PARTITION` (several per statement, or by one of two partition columns) | works with read-only S3 |
| `PARTITION (...) SET LOCATION` to a new base | works, takes effect immediately |
| `SET LOCATION` to the current path or another partition's path | fails: "partition location already exists" |
| `SHOW PARTITIONS` | returns partition values only |
| `DESCRIBE TABLE EXTENDED t PARTITION (...)` | returns the partition location (one partition per statement) |
| `ADD PARTITION` on a path that does not exist | Databricks tries to **write** `<path>/.databricks_tmp_ucs_mkdirs`; blocked by the bucket policy |
| `RENAME PARTITION` | not metadata-only: tries to create a folder under the table root; blocked by the bucket policy |
| Two external tables over overlapping paths | refused (`LOCATION_OVERLAP`): one Databricks table per QuestDB table directory |
| Custom `TBLPROPERTIES` | accepted and readable through the Unity Catalog REST API; partition metadata lives in Unity Catalog's own storage, nothing is written to the bucket |
| `ALTER TABLE ... ADD COLUMNS` | works; older files read NULL |
| `TIMESTAMP` partition column | accepted |
| `INT64 TIMESTAMP(NANOS)` declared as `TIMESTAMP` | fails: "Unsupported time unit in Parquet TimestampType" |
| Same column declared as `BIGINT` | exact nanosecond values; `timestamp_micros(ts DIV 1000)` converts |
| UUID (`FIXED_LEN_BYTE_ARRAY(16)` + UUID) | reads as `BINARY` (16 bytes, matches QuestDB) |
| QuestDB raw binary arrays (5.0 always, 4.x default) | reads as `BINARY` in QuestDB's native layout |
| Parquet `LIST` arrays (4.x with raw encoding off) | reads natively as `ARRAY<ARRAY<DOUBLE>>` |
| Microsecond timestamps | read as `TIMESTAMP` directly |
| A registered partition whose object QuestDB garbage collected | reads as empty, **with no error** |

### Why partition metadata matters for speed

A table registered by letting Databricks discover `year=/month=/day=/hour=` folders
has no partition metadata, so every query first lists the whole table directory in
object storage, and across regions when the metastore and the bucket are in
different ones. On one such table a query took about **100 seconds, of which 99.5
were planning** and 0.2 execution, on every run. With `partitionMetadataEnabled`,
partitions come from Unity Catalog and only the folders a query needs are read; the
test tables answered in 2 to 4 seconds.

### Rejected: Delta shallow clone

A Delta shallow clone would keep a Delta log, with file statistics, outside
QuestDB's bucket and give `ts` pruning without a partition column. It does not work
here:

- Unity Catalog only shallow-clones **managed** tables
  (`CANNOT_SHALLOW_CLONE_NON_UC_MANAGED_TABLE_AS_SOURCE_OR_TARGET`), and these must
  be external tables.
- Clone reads the Parquet schema itself and fails on nanosecond timestamps
  (`Illegal Parquet type: INT64 (TIMESTAMP(NANOS,true))`), whatever the table
  declares.
- A deep clone would work but copies the data, which defeats zero-copy.

## Protecting QuestDB's files

The registered objects are the only copy of the cold data, and QuestDB must stay
their only writer and deleter. Databricks must never write, delete or rewrite them.

1. **Read-only cloud credentials for Databricks.** The Unity Catalog storage
   credential's role allows only reads and listing. On S3 that is `s3:GetObject`,
   `s3:ListBucket` and `s3:GetBucketLocation`.
2. **A bucket policy that denies writes to Databricks roles.** Any role named
   `databricks-uc-*` gets an explicit deny on `s3:Put*`, `s3:Delete*`,
   `s3:AbortMultipartUpload`, `s3:RestoreObject` and `s3:Replicate*`. It survives
   anyone re-running Databricks' role setup, and it stopped every folder-creating
   command above.
3. **Why the UC external location is not marked read-only.** Unity Catalog's
   `read_only` flag also blocks partition DDL (`ALTER TABLE ... ADD/DROP PARTITION`
   fails with "cannot write to a read-only external location"), so read-only is
   enforced in the cloud instead (1 and 2).
4. **Predictive optimization and auto maintenance disabled** on every schema the
   tool writes to. They only act on managed Delta tables, and these are external
   Parquet tables, but the tool still checks the effective flag (REST, no compute)
   and refuses to run if it is enabled.
5. **Never run** `MSCK REPAIR TABLE`, `VACUUM`, `OPTIMIZE`, `CONVERT TO DELTA` or
   `RENAME PARTITION` on these tables, never create a managed table or volume over
   a QuestDB root, and never add a lifecycle rule on the root.
6. **Bucket versioning on**, so a mistaken delete can be undone.
7. **Self-check.** `--verify-read-only` calls Unity Catalog's
   `validate-storage-credentials` (no compute) and refuses to sync unless WRITE
   fails.

## Architecture

The tool runs outside Databricks (a laptop, a cron host, a container). It needs:

- **QuestDB over QWP** (`questdb` client 6.x, connect string in `QDB_CLIENT_CONF`):
  `tables()` and `table_cold_partitions()` are the source of truth. The bucket is
  never listed.
- **Read-only access to the object store** for Parquet footers, to build and
  check the schema. Only footers are read, only for files being added.
- **Databricks** through the official `databricks-sdk`. It uses the Unity Catalog
  REST API (tables, properties, schema flags, validation) and the SQL Statement
  Execution API on a SQL warehouse for partition DDL. Auth uses the SDK's standard
  sources (`DATABRICKS_HOST` and `DATABRICKS_TOKEN`, or a `~/.databrickscfg`
  profile); never a command-line token.

The QuestDB side adapts `questdb_cold.py` from iceberg-questdb (states, layouts,
`ColdStore`, the `--store` parser and URI mapping), copied rather than shared, so
each repo stands alone.

## Table model

One Databricks table per QuestDB table directory (`<table~id>`).

```sql
CREATE TABLE <catalog>.<schema>.<questdb table name> (
  ts BIGINT,               -- or TIMESTAMP for microsecond tables, see Types
  ...,                     -- QuestDB columns, from the Parquet footer
  qdb_partition TIMESTAMP, -- partition start, the same for every partition unit
  qdb_base STRING          -- folder of the partition's current object
)
USING PARQUET
PARTITIONED BY (qdb_partition, qdb_base)
LOCATION '<root uri>/<table~id>/'
TBLPROPERTIES (
  'partitionMetadataEnabled' = 'true',
  'questdb.registered-by'    = 'questdb',
  'questdb.table-dir'        = '<table~id>',
  'questdb.synced-state'     = '<hash of the registered set>',
  'questdb.parquet-schema'   = '<column encodings of the registered files>'
);
```

- Each partition's `LOCATION` is the folder of its current object: a 5.0 base
  (`<table~id>/<ts>-<seqTxn>-<metaVer>/`) or a 4.x Hive folder
  (`<table~id>/year=.../hour=.../`). Both layouts can mix in one table.
- **One time partition column.** `qdb_partition` is the partition start from
  `table_cold_partitions()`, not parsed from the folder name, so 4.x Hive
  partitions and 5.0 bases get it the same way. It covers every QuestDB unit with
  one column: `PARTITION BY 5|10|15|20|30 MINUTES` (QuestDB #8321), `HOUR`, `DAY`,
  `WEEK`, `MONTH` and `YEAR`. `year/month/day/hour` columns would need a fifth
  column for sub-hour tables and do not fit `WEEK`.
- The designated timestamp cannot be the partition column: on Parquet tables a
  partition column's value is one constant per partition, taken from the catalog,
  so every row would read back with the partition start.
- A filter on `ts` alone does not prune partitions (Parquet tables have no
  partition transforms); it only skips row groups by footer stats. The README
  tells users to add a `qdb_partition` condition.
- Table names are QuestDB's, lower-cased, with any character outside `[a-z0-9_]`
  replaced by `_`.

## Sync state

The sync compares what QuestDB serves with what Databricks has registered. Reading
each partition's location takes one `DESCRIBE ... PARTITION` per partition, which
is too slow and too costly for tables with thousands of partitions.

**The base is a second partition column, `qdb_base`.** A single `SHOW PARTITIONS`
then returns the full registered state, values and bases, without opening a single
file. That also covers the case where QuestDB has already deleted an object (sync
after GC). `qdb_base` is the partition folder relative to the table directory, for
example `1797292800000000000-9-0` or `year=2026/month=12/day=15/hour=08`.
`SHOW PARTITIONS` prints values unescaped
(`qdb_partition=2026-12-15 08:00:00/qdb_base=year=2026/month=12/day=15/hour=08`), so
the tool takes everything after the first `/qdb_base=`.

**Skip the warehouse when nothing changed.** After each successful sync the tool
stores a hash of the registered set in `questdb.synced-state`. The next run reads
that property through the REST API (no compute), hashes QuestDB's current set, and
only starts the warehouse when they differ. For a quiet table a 15-minute cron
then costs no Databricks compute. If a sync fails halfway the stored hash is stale,
so the next run does a full diff. `--full` forces the diff.

**Time zones.** Partition literals carry an explicit `+00:00`, and partitions are
dropped by `qdb_base` alone, so a warehouse session time zone other than UTC cannot
misidentify a partition.

## Sync algorithm (per table)

1. `wanted` = `{qdb_base -> (partition start, folder URI)}` for rows of
   `table_cold_partitions(t)` in state `active` (5.0) or `sealed` (4.x). Skip
   `pending`, `deleting` and 4.x `live`; stop on any unknown state.
2. Fingerprint check (above). Equal: done, no compute.
3. `registered` = the `qdb_base` values from `SHOW PARTITIONS`.
4. `to_add = wanted - registered`, `to_drop = registered - wanted`. A moved
   partition shows up as one add plus one drop with the same `qdb_partition`.
5. **Type check before any change**: read the footer of every file in `to_add`
   and compare each column, whole (all its Parquet leaves, physical and logical
   types), with the signature stored in `questdb.parquet-schema`. Any difference
   (for example a mixed array encoding) stops this table with no changes. A file
   may lack a column (Databricks reads NULL) or bring a new one (QuestDB
   `ADD COLUMN`), which is added with `ALTER TABLE ... ADD COLUMNS`.
6. Apply: `ALTER TABLE ... ADD PARTITION` for all additions, then
   `ALTER TABLE ... DROP PARTITION` for all removals (100 partitions per
   statement), then update the table properties.
7. Guards, as in the Iceberg tool: refuse an empty `wanted` set unless
   `--allow-empty`; refuse to touch a table without the tool's marker or registered
   for another QuestDB directory; a failed QuestDB query changes nothing;
   `--dry-run` prints the SQL without running it.

**Not atomic across statements.** Iceberg applied a sync in one commit; here
additions and removals are separate statements. With add-then-drop, a moved
partition is visible twice for the second or so between them. The alternative
(drop then add) leaves a short gap instead. Moves only happen after a re-upload or
a compaction, so the window is rare. A run that stops between the two statements
leaves the duplicate until the next run, whose diff removes it (the old folder is no
longer wanted). A fully atomic move is not available: `RENAME PARTITION` is not
metadata-only, and `SET LOCATION` cannot be used without reading every partition's
location.

**Run the sync more often than QuestDB's GC grace period** (30 minutes by
default), for example every 15 minutes. If QuestDB deletes an object Databricks
still references, Databricks treats the partition as empty, with no error: a test
table read 197 rows instead of 269 after QuestDB garbage collected two partitions.
The next sync dropped the stale registrations without opening them and added the
current objects, after which the counts matched QuestDB again.

**Staleness is detected by asking the object store.** For each folder the sync is
about to drop, it checks whether `<folder>/data.parquet` still exists (one request
per dropped folder; most runs drop none, and no warehouse is involved). A definite
"not found" means QuestDB garbage collected the object while Databricks pointed at
it: the sync warns and exits with code 3 (synced, but the catalog had been stale;
2 is argparse's usage error). Any other error counts as unknown, never as stale.
What readers saw meanwhile depends on the cause: a moved partition read as empty
after the deletion (rows missing), while a dropped one kept its rows until the
deletion, after which reading it as empty was correct.

`table_cold_partitions()` cannot be used for this: it returns one row per partition,
for its newest active, otherwise deleting, otherwise pending base. The previous base
of a moved partition therefore vanishes from it at once, although QuestDB deletes the
object only after the grace period, so "absent from the function" fires on every
ordinary move. No SQL function lists all bases.

Verified end to end on QuestDB Enterprise 5.0 (with the partition grace period set to
3 minutes): a sync right after `COMPACT PARTITION`, while the old base was already
absent from `table_cold_partitions()` but still in the bucket, swapped the partition
with no warning and exit code 0; after moving one partition and dropping another and
waiting for QuestDB to delete both objects, the next sync reported both as stale and
exited with 3; the counts then matched QuestDB, and a follow-up run exited 0 with no
warehouse statement.

A "last sync" timestamp property was considered and rejected:
writing it on every run needs a SQL statement, which would wake the warehouse on
runs that otherwise use no compute; and a cron that stops running is better caught
by the scheduler's own monitoring.

## All tables, renames and drops

`--all-tables` reconciles first, then syncs every QuestDB table with cold
partitions. One table failing does not stop the others, and the exit code is
non-zero if any failed.

Reconcile reads the tool's tables through the Unity Catalog REST API (no compute),
using the `questdb.registered-by` marker and `questdb.table-dir`:

- **Directory still in `tables()` under a new name:** QuestDB renamed the table;
  run `ALTER TABLE ... RENAME TO` (catalog only), and rename the `_ts` view.
- **Directory gone from `tables()`:** report it. Drop the Databricks table (external,
  so metadata only) and its view only with `--drop-missing`, because a table hidden
  by permissions also disappears from `tables()`. If `tables()` returns no tables
  at all, treat nothing as dropped.

## Types

| QuestDB | Parquet in cold storage | Databricks column |
|---|---|---|
| TIMESTAMP (micros) | INT64 TIMESTAMP(MICROS, UTC) | `TIMESTAMP` |
| TIMESTAMP_NS | INT64 TIMESTAMP(NANOS, UTC) | `BIGINT` (nanoseconds since epoch) |
| UUID | FIXED_LEN_BYTE_ARRAY(16) UUID | `BINARY` |
| SYMBOL, VARCHAR, STRING | BYTE_ARRAY String | `STRING` |
| DOUBLE[][] (5.0, and 4.x default) | BYTE_ARRAY, QuestDB native layout | `BINARY` |
| DOUBLE[][] (4.x, raw encoding off) | LIST of LIST of DOUBLE | `ARRAY<ARRAY<DOUBLE>>` |
| numeric, boolean, ... | native | native |

For tables with nanosecond columns the tool creates a view by default,
`<table>_ts`, exposing each of them as `TIMESTAMP` (floored to microseconds, exact
for pre-1970 values too: `(ns - pmod(ns, 1000)) DIV 1000`) next
to `<column>_ns` with the exact value. The nanosecond columns come from the stored
signature, so the view is recreated when it is missing (checked through REST) or
when columns are added (a view fixes its column list when it is created).
`--no-ns-view` turns it off. Decoding binary arrays (int32 dimensions, then
little-endian doubles) is a known gap; a SQL UDF could do it later.

## Storage backends

QuestDB cold storage supports `s3`, `azblob`, `gcs` and `fs`. The tool takes
QuestDB's own `cold.storage.object.store` string (`--store` or `QDB_COLD_STORE`),
keeps only the location keys, and ignores credentials in it (readers use their own
read-only credentials).

| QuestDB store | Databricks URI | Databricks support |
|---|---|---|
| `s3::bucket=B;root=R` | `s3://B/R/` | Databricks on AWS (tested end to end) |
| `azblob::...;container=C;account_name=A;root=R` | `abfss://C@A.dfs.core.windows.net/R/` | Azure Databricks (ADLS Gen2); S3 is also readable from Azure Databricks |
| `gcs::bucket=B;root=R` | `gs://B/R/` | Databricks on Google Cloud |
| `fs::root=/path` | none | not supported: Unity Catalog external locations are object storage only |

Registration was tested end to end on Databricks on AWS only. The QuestDB side and
the footer checks are tested against every backend (S3, a filesystem, Azurite and
fake-gcs-server); the Azure and GCS SQL is generated and unit tested, but not run
against Databricks.

## Command line

See the README. `questdb_to_databricks.py --catalog C --schema S (--table T |
--all-tables)`, with `--reconcile`, `--drop-missing`, `--dry-run`, `--allow-empty`,
`--rebuild`, `--full`, `--verify-read-only` and `--no-ns-view`.

## Tests

Databricks compute is metered, so tests are layered:

1. **Unit tests, no network:** the store parser, URI mapping, the diff,
   fingerprints, `SHOW PARTITIONS` parsing, SQL generation, type mapping and the
   column signature checks.
2. **Integration tests, no Databricks** (`QDB_IT=1`): live QuestDB servers on S3, a
   filesystem, Azurite and fake-gcs-server. Each lists a table's cold partitions over
   QWP and reads every footer as a first sync would. This includes a table with
   mixed array encodings (refused), a `PARTITION BY 15 MINUTES` table, and 4.x
   `live` skipping.
3. **Databricks, S3 only, small tables in a scratch schema:** register, a moved
   partition (late rows plus `COMPACT PARTITION`), a dropped partition, a sync after
   the 30-minute GC, QuestDB `ADD COLUMN`, `RENAME TABLE`, `DROP TABLE`, and an
   unchanged run that must not start the warehouse. Row counts were compared with
   QuestDB after every step, and the bucket was checked for objects Databricks
   could have written (none).
4. **Databricks, QuestDB 4.2.1 cold storage (Hive keys):** two nanosecond tables,
   one with arrays as raw binary and one as Parquet LIST, registered through the
   same sync path (the partition list built from the immutable `sealed` keys, as the
   server was no longer running). Row counts matched the footers in all 18
   partitions, LIST arrays read as `ARRAY<ARRAY<DOUBLE>>`, and the `_ts` view's
   microsecond floor matched the exact nanoseconds on every row (also checked on
   negative values: -1500 ns floors to -2 us, where plain division gives -1).
