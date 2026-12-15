# databricks-questdb

> [!NOTE]
> This repository is an **example of QuestDB to Databricks integration**, not a
> production-hardened tool. It is the Databricks counterpart of
> [iceberg-questdb](https://github.com/javier/iceberg-questdb).

Register QuestDB Enterprise cold storage Parquet in Databricks Unity Catalog
**without copying, rewriting or deleting any file** (zero-copy), and keep it in sync.
Each QuestDB table becomes one external Parquet table whose partitions point at the
folders QuestDB already wrote, so the same data is queryable from Databricks while it
stays exactly where QuestDB put it.

One command, run from cron, syncs every QuestDB table with cold partitions, follows
table renames and, on request, drops.

> [!CAUTION]
> **The Parquet files belong to QuestDB, not to Databricks.** They are the only copy of
> your cold data. Read [Protecting QuestDB's files](#protecting-questdbs-files) before
> you point Databricks at them.

> [!IMPORTANT]
> **Sync well within QuestDB's garbage collection grace period**
> (`cold.storage.gc.partition.grace.period`, 30 minutes by default), for example every
> 15 minutes from cron. When QuestDB moves or drops a partition it deletes the old
> object after that period. If Databricks still points at it, Databricks does **not**
> fail: it reads the partition as empty, so a moved partition's rows silently go
> missing from queries until the next sync (verified: 197 rows instead of 269). A sync
> that finds the catalog had gone stale says so and exits with code 3, so cron
> monitoring can alert on it.

## Protecting QuestDB's files

QuestDB must stay the only writer and deleter of its cold storage. Anything else that
deletes or rewrites one of its objects causes data loss in QuestDB itself.

What would damage QuestDB's files from the Databricks side:

| Operation | Effect |
|---|---|
| `VACUUM`, `OPTIMIZE`, `CONVERT TO DELTA` on a table over QuestDB's root | deletes or rewrites QuestDB's objects, or writes a `_delta_log` into its bucket |
| Predictive optimization or auto maintenance on the schema | runs the above automatically |
| `ALTER TABLE ... RENAME PARTITION` | tries to create a folder (a marker object) in QuestDB's bucket |
| `MSCK REPAIR TABLE` | re-registers partitions by listing folders, which picks up objects QuestDB is about to delete |
| `ALTER TABLE ... ADD PARTITION` on a path that does not exist | Databricks tries to create the folder |
| A managed table or volume whose storage overlaps QuestDB's root | Databricks owns and cleans up that storage |
| Object store lifecycle rules on QuestDB's root | expire or move live objects |

How to protect them, strongest first:

1. **Read-only cloud credentials for Databricks.** The Unity Catalog storage credential
   for QuestDB's bucket gets only `s3:GetObject`, `s3:ListBucket` and
   `s3:GetBucketLocation` (Azure: Storage Blob Data Reader; GCS:
   `roles/storage.objectViewer`). If Databricks created the role for you, remove every
   write and delete permission from its policy.
2. **A bucket policy that denies writes to Databricks.** An explicit deny wins over
   anything a role allows, and it survives someone re-running Databricks' role setup:

   ```json
   {
     "Effect": "Deny",
     "Principal": "*",
     "Action": ["s3:Put*", "s3:Delete*", "s3:AbortMultipartUpload", "s3:RestoreObject",
                "s3:Replicate*", "s3:BypassGovernanceRetention"],
     "Resource": ["arn:aws:s3:::BUCKET", "arn:aws:s3:::BUCKET/*"],
     "Condition": {"ArnLike": {"aws:PrincipalArn": "arn:aws:iam::ACCOUNT:role/databricks-uc-*"}}
   }
   ```

   Verified: with it in place, the folder-creating commands above fail with
   `AccessDenied ... explicit deny in a resource-based policy` and nothing is written.
3. **Do not mark the Unity Catalog external location read-only.** That flag would be
   the obvious choice, but it also blocks `ALTER TABLE ... ADD/DROP PARTITION`, which
   the sync needs. Read-only is enforced by 1 and 2 instead.
4. **Predictive optimization off** on the schema the tool writes to:
   `ALTER SCHEMA catalog.schema DISABLE PREDICTIVE OPTIMIZATION`. The tool refuses to run
   otherwise.
5. **Check it.** `--verify-read-only` asks Unity Catalog to validate the external
   location (no compute) and refuses to sync unless the write test fails.
6. **Enable bucket versioning** and keep QuestDB's own backups, so a mistaken delete can
   be undone.

## How it works

Which files to register comes from QuestDB's `table_cold_partitions()` over QWP, never
from listing the bucket. From QuestDB Enterprise 5.0 every version of a partition has
its own key (`<table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet`); a
re-upload or a compaction of late rows moves the partition to a new key, and the old
one is garbage collected after `cold.storage.gc.partition.grace.period` (30 minutes by
default). Partitions uploaded by 4.x keep Hive-style keys (`year=.../hour=.../`), and
both layouts can mix in one table.

Each Databricks table has two partition columns:

- `qdb_partition` (`TIMESTAMP`): the partition start, the same for every QuestDB
  partition unit, from `5 MINUTES` to `YEAR`.
- `qdb_base` (`STRING`): the folder of the partition's current object. It makes one
  `SHOW PARTITIONS` enough to know everything that is registered, without opening a file.

Every run makes the Databricks partitions match QuestDB: partitions QuestDB serves and
Databricks lacks are added, and partitions Databricks has and QuestDB no longer serves
(moved, dropped or expired) are dropped. Dropping is catalog metadata only, so it also
works after QuestDB has deleted the object. Partitions in state `active` (5.0) or
`sealed` (4.x) are registered; `pending`, `deleting` and 4.x `live` are not, and any
unknown state stops the run.

Before a file is registered, the tool reads its Parquet footer and compares every
column's encoding with the table. A mismatch stops that table with no changes.

A hash of the registered partitions is kept in the table property
`questdb.synced-state`. When QuestDB's state still matches it, the run stops after a
Unity Catalog REST call: **an unchanged table costs no Databricks compute**, so a
15-minute cron does not keep a warehouse running.

**A sync is not one atomic commit.** Additions run before removals, as separate
statements, because Unity Catalog has no transaction across partition statements and
`RENAME PARTITION` is not metadata-only. A partition that moved is therefore counted
twice for the second or so between them (dropping first would undercount instead). If
a run stops between the two, the duplicate stays until the next run, which removes it:
the old folder is no longer one QuestDB serves.

## Querying

**Filter on `qdb_partition`** to read only the partitions you need:

```sql
SELECT symbol, avg(price)
FROM qdb.trades
WHERE qdb_partition >= TIMESTAMP '2026-12-15 08:00:00'
  AND qdb_partition <  TIMESTAMP '2026-12-15 10:00:00'
GROUP BY symbol;
```

A filter on the designated timestamp alone does not skip partitions (Parquet tables
have no partition transforms); Databricks still opens every file's footer first. Add a
`qdb_partition` condition next to it.

Partition metadata in Unity Catalog also makes planning fast. A table registered the
old way, letting Databricks discover `year=/month=/day=/hour=` folders, lists the whole
table directory on every query; on a demo table that was 99.5 of a 100-second query.

## Types

| QuestDB | Parquet in cold storage | Databricks column |
|---|---|---|
| `TIMESTAMP` | INT64 TIMESTAMP(MICROS, UTC) | `TIMESTAMP` |
| `TIMESTAMP_NS` | INT64 TIMESTAMP(NANOS, UTC) | `BIGINT`, nanoseconds since the epoch |
| `UUID` | FIXED_LEN_BYTE_ARRAY(16), UUID | `BINARY` |
| `SYMBOL`, `VARCHAR`, `STRING` | BYTE_ARRAY, String | `STRING` |
| `DOUBLE[][]`, 5.0 and 4.x default | BYTE_ARRAY, QuestDB's native layout | `BINARY` |
| `DOUBLE[][]`, 4.x with `cairo.partition.encoder.parquet.raw.array.encoding.enabled=false` | LIST of LIST of DOUBLE | `ARRAY<ARRAY<DOUBLE>>` |
| numeric, `BOOLEAN`, `DATE` | native | native |

Databricks cannot read nanosecond Parquet timestamps as `TIMESTAMP` ("Unsupported time
unit in Parquet TimestampType"); as `BIGINT` they keep every digit. For every table
with nanosecond columns the tool also creates a view, `<table>_ts`, where each of
them is a `TIMESTAMP` (floored to microseconds) next to `<column>_ns` with the exact
value; the other columns pass through. The view is kept up to date when columns are
added, recreated if it goes missing, renamed with its table and dropped with it.
`--no-ns-view` turns this off.

```sql
SELECT ts, ts_ns, sym, px FROM qdb.trades_ts WHERE qdb_partition = TIMESTAMP '2026-12-15 05:00:00';
-- 2026-12-15T05:00:16.907Z | 1797310816907401000 | A | 273.0
```

Binary arrays hold QuestDB's own layout (int32 dimension sizes, then little-endian
doubles) and are not decoded yet. On QuestDB 5.0 cold storage always writes arrays this
way.

A QuestDB `ADD COLUMN` is followed automatically (`ALTER TABLE ... ADD COLUMNS`; older
files read `NULL`). A column whose type or encoding changes is refused.

## Requirements

- QuestDB Enterprise with cold storage, 4.x or 5.0.
- Python 3.10+, `pip install -r requirements.txt`.
- Databricks with Unity Catalog: an external location covering QuestDB's cold storage
  root (read-only credentials as above), a schema with predictive optimization off,
  and a SQL warehouse.
- Read-only credentials for the object store, used to read Parquet footers: an AWS
  profile (`--aws-profile`), `AZURE_STORAGE_SAS_TOKEN` or `AZURE_STORAGE_ACCOUNT_KEY`,
  or Google application default credentials.

## Usage

```bash
export QDB_CLIENT_CONF='wss::addr=questdb.example.com:9000;token=...;'
export QDB_COLD_STORE='s3::bucket=my-bucket;root=cold;region=eu-west-1;'   # server.conf's cold.storage.object.store
export DATABRICKS_HOST=https://dbc-xxxxxxxx-xxxx.cloud.databricks.com
export DATABRICKS_TOKEN=...            # or --databricks-profile from ~/.databrickscfg
export DATABRICKS_WAREHOUSE_ID=...

# One table
python questdb_to_databricks.py --catalog main --schema questdb --table trades

# Everything, from cron every 15 minutes: renames are followed, drops only reported
python questdb_to_databricks.py --catalog main --schema questdb --all-tables
```

| Flag | Meaning |
|---|---|
| `--store` | QuestDB's `cold.storage.object.store` string (default `$QDB_COLD_STORE`); credentials in it are ignored |
| `--questdb` | QWP connect string (default `$QDB_CLIENT_CONF`) |
| `--catalog`, `--schema` | where the tables go |
| `--warehouse-id` | SQL warehouse for partition statements (default `$DATABRICKS_WAREHOUSE_ID`) |
| `--table` / `--all-tables` | one table, or reconcile and sync all of them |
| `--reconcile` | follow QuestDB renames and drops first (always on with `--all-tables`) |
| `--drop-missing` | drop Databricks tables whose QuestDB table is gone (metadata only) |
| `--dry-run` | print the SQL, change nothing |
| `--allow-empty` | sync even when QuestDB reports no registrable partitions |
| `--rebuild` | drop the Databricks table (metadata only) and register it again |
| `--full` | compare partitions even when the stored state matches |
| `--verify-read-only` | have Unity Catalog confirm it cannot write to the location first |
| `--no-ns-view` | do not create the `<table>_ts` view for nanosecond tables |

Exit codes: `0` success; `1` a table failed (others still sync); `2` invalid
arguments; `3` everything synced, but the catalog had been stale: some registered
partitions pointed at objects QuestDB had already deleted, so queries saw outdated
data for them before this run (a moved partition read as empty; a dropped one kept its
rows until the deletion). See the note at the top: sync more often. To tell, the sync
asks the object store whether each folder it is about to drop still has its object
(one request per dropped folder, usually none); any error there counts as unknown,
not stale. When QuestDB returns no partitions at all for a table, the sync refuses to
empty it unless `--allow-empty` is given.

### Renames and drops

Every table the tool creates carries `questdb.registered-by=questdb` and
`questdb.table-dir=<table~id>`. QuestDB keeps a table's directory across `RENAME TABLE`,
so the next `--all-tables` (or `--reconcile`) run renames the Databricks table to match.
When the directory disappears from `tables()`, the table is reported, and dropped
(catalog only, files untouched) only with `--drop-missing`, because a table hidden by
permissions disappears from `tables()` too. The tool never touches a table without its
marker.

## Storage backends

QuestDB cold storage supports S3, Azure Blob Storage, Google Cloud Storage and a
filesystem. The tool takes QuestDB's own store string for all of them:

| QuestDB store | Registered as | Databricks |
|---|---|---|
| `s3::bucket=B;root=R;...` | `s3://B/R/...` | Databricks on AWS (tested end to end) |
| `azblob::...;container=C;account_name=A;root=R;` | `abfss://C@A.dfs.core.windows.net/R/...` | Azure Databricks, ADLS Gen2 |
| `gcs::bucket=B;root=R;...` | `gs://B/R/...` | Databricks on Google Cloud |
| `fs::root=/path;...` | not supported | Unity Catalog external locations are cloud object storage only |

The QuestDB side and the footer checks are tested against all four backends (S3,
Azurite, fake-gcs-server and a local filesystem). Registration in Databricks is tested
on AWS only, with both QuestDB 5.0 per-version keys and 4.x Hive keys.

## Tests

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt pytest
.venv/bin/python -m pytest tests                    # unit tests, no network
```

### Integration tests

`tests/test_backends.py` runs against live QuestDB Enterprise servers and their
object stores, without Databricks. For each backend it lists a table's cold
partitions over QWP and reads every Parquet footer the way a first sync would. It
expects, on localhost:

| Port | QuestDB cold storage | Tables |
|---|---|---|
| 19000 | 5.0, `s3::bucket=$QDB_IT_S3_BUCKET;root=cold;` | `t5s` (nanosecond timestamp, UUID, array) |
| 29000 | 4.2.1, same bucket, `root=cold421` | `t4arr` (arrays as raw binary), `t4arr2` (arrays as Parquet LIST) |
| 39000 | 5.0, `fs::root=$QDB_IT_DIR/fsstore/cold;` | `tfsns`, `tsub` (`PARTITION BY 15 MINUTES`), `tfsarr` (mixed array encodings, must be refused) |
| 49000 | 5.0 on Azurite (`127.0.0.1:10000`, account `devstoreaccount1`, container `qdb-cold`, root `cold`) | `tazns` |
| 59000 | 5.0 on fake-gcs-server (`localhost:4443`, bucket `qdb-cold`, root `cold`) | `tgcsns` |

```bash
QDB_IT=1 QDB_IT_DIR=/path/to/test-env QDB_IT_S3_BUCKET=my-test-bucket QDB_IT_AWS_PROFILE=dev \
  .venv/bin/python -m pytest tests
```

| Variable | Meaning |
|---|---|
| `QDB_IT=1` | enable the integration tests |
| `QDB_IT_DIR` | folder holding `fsstore/cold` (the filesystem store) and `azurite_ro.sas` (a read+list SAS for Azurite) |
| `QDB_IT_S3_BUCKET` | bucket of the S3 servers; the S3 cases are skipped without it |
| `QDB_IT_S3_REGION` | its region (default `eu-west-1`) |
| `QDB_IT_AWS_PROFILE` | AWS profile for reading it (default: the AWS default credential chain) |

The Databricks scenarios (moves, drops, sync after garbage collection, renames) are
run by hand against a scratch schema. See [DESIGN.md](DESIGN.md) for the design and
what was verified on Databricks.

## License

Apache License 2.0. See [LICENSE](LICENSE).
