"""Zero-copy register QuestDB cold storage Parquet in Databricks Unity Catalog, and keep it in sync.

Each QuestDB table becomes one external Parquet table in Unity Catalog whose
partitions point at the folders QuestDB's cold storage already holds. No file is
copied, rewritten or deleted, and Databricks needs only read access to the bucket.

Which files to register comes from QuestDB's `table_cold_partitions()` over QWP, not
from listing the bucket: from QuestDB Enterprise 5.0 a partition moves to a new key
when it is re-uploaded or its late rows are compacted, and the old key is garbage
collected after `cold.storage.gc.partition.grace.period` (30 minutes by default).
Every run makes the Databricks partitions match QuestDB:

- partitions QuestDB serves and Databricks lacks are added,
- partitions Databricks has and QuestDB no longer serves (moved, dropped or
  expired) are dropped. Dropping is catalog metadata only and never opens the
  object, so it also works after QuestDB has deleted it.

The table carries two partition columns: `qdb_partition`, the partition start as a
TIMESTAMP (filter on it so Databricks reads only the partitions a query needs), and
`qdb_base`, the folder of the partition's current object. With the folder in the
partition value, one `SHOW PARTITIONS` returns everything registered without
reading any file.

A hash of the registered partitions is kept in the table property
`questdb.synced-state`. A run whose QuestDB state matches it reads that property
through the Unity Catalog REST API and stops there, so an unchanged table costs no
Databricks compute.

Run it more often than the garbage collection grace period, for example every 15
minutes. If QuestDB deletes an object Databricks still references, Databricks
treats that partition as empty: queries silently return fewer rows until the next
sync, with no error.

The objects belong to QuestDB. Give Databricks read-only credentials on QuestDB's
bucket, deny writes and deletes there in a bucket policy, and never run MSCK
REPAIR, VACUUM, OPTIMIZE or CONVERT TO DELTA on these tables. See the README.
"""
import argparse
import hashlib
import json
import os
import re
import sys
from collections import namedtuple
from datetime import timezone

from databricks_uc import Databricks, full_name, quote_ident, string_literal
from questdb_cold import (REGISTERED_STATES, ColdStore, SyncError, base_of, check_states,
                          fetch_cold_partitions, fetch_tables, summarize, table_dir_of)

PARTITION_COL = "qdb_partition"
BASE_COL = "qdb_base"
MARKER = "questdb.registered-by"
MARKER_VALUE = "questdb"
PROP_TABLE_DIR = "questdb.table-dir"
PROP_STATE = "questdb.synced-state"
PROP_SCHEMA = "questdb.parquet-schema"
VIEW_SUFFIX = "_ts"
# Partitions per ALTER TABLE statement.
CHUNK = 100
# Exit code when the sync worked but found the catalog had been stale (argparse uses 2).
EXIT_STALE = 3

Wanted = namedtuple("Wanted", ["base", "start", "uri", "path"])


# Pure planning: no QuestDB, no Databricks. Unit tested.

def databricks_table_name(questdb_name):
    """Unity Catalog table name for a QuestDB table.

    Unity Catalog stores names in lower case and does not allow every character
    QuestDB does; anything outside [a-z0-9_] becomes '_'.
    """
    name = re.sub(r"[^a-z0-9_]", "_", questdb_name.lower())
    return name if name and not name[0].isdigit() else f"t_{name}"


def wanted_partitions(partitions, root_uri):
    """Map each registrable partition's base folder to what it should be registered as."""
    check_states(partitions)
    wanted = {}
    for p in partitions:
        if p.state not in REGISTERED_STATES:
            continue
        base = base_of(p.path)
        if base in wanted:
            raise SyncError(f"QuestDB reports two registrable partitions in folder {base!r}")
        folder = p.path.strip("/").rsplit("/", 1)[0]
        wanted[base] = Wanted(base, p.timestamp, f"{root_uri}{folder}/", p.path)
    return wanted


def table_dir(partitions):
    dirs = {table_dir_of(p.path) for p in partitions}
    if len(dirs) > 1:
        raise SyncError(f"partitions span several table directories: {sorted(dirs)}")
    return dirs.pop() if dirs else None


def fingerprint(wanted):
    """Stable hash of the registered set (folder, partition start, location)."""
    h = hashlib.sha256()
    for base in sorted(wanted):
        w = wanted[base]
        h.update(f"{base}\t{timestamp_text(w.start)}\t{w.uri}\n".encode())
    return h.hexdigest()


def parse_show_partitions(rows):
    """The registered base folders, from SHOW PARTITIONS rows.

    Rows look like `qdb_partition=2026-12-15 08:00:00/qdb_base=year=2026/month=12/day=15/hour=08`.
    Values are not escaped, so `qdb_base` (the last partition column) is everything after
    the first `/qdb_base=`; `qdb_partition` never contains a slash.
    """
    marker = f"/{BASE_COL}="
    bases = set()
    for row in rows:
        text = row[0]
        if not text.startswith(f"{PARTITION_COL}=") or marker not in text:
            raise SyncError(f"unexpected SHOW PARTITIONS row {text!r}")
        bases.add(text.split(marker, 1)[1])
    return bases


def plan(wanted, registered):
    """(to_add, to_drop): partitions to register and base folders to drop."""
    to_add = [wanted[b] for b in sorted(set(wanted) - registered)]
    to_drop = sorted(registered - set(wanted))
    return to_add, to_drop


def stale_bases(to_drop, exists):
    """Registered folders whose object is already gone: QuestDB garbage collected it.

    `exists(base)` asks the object store and returns True, False, or None when it
    cannot tell. Only a definite False counts: any error is "unknown, not stale".

    table_cold_partitions() cannot answer this. It has one row per partition, for its
    newest base only, so the previous base of a moved partition vanishes from it at
    once even though QuestDB deletes the object only after the grace period. Asking
    the store costs one request per folder being dropped, and most runs drop none.

    A folder that is gone while still registered means the previous sync ran too long
    ago. What readers saw meanwhile depends on why it went: a moved partition read as
    empty after the deletion (rows missing), while a dropped one kept its rows until
    the deletion.
    """
    return [b for b in to_drop if exists(b) is False]


def _by_column(signature):
    """Group a signature's leaves by top-level column, keeping file order."""
    groups = {}
    for leaf in signature:
        groups.setdefault(leaf[0].split(".", 1)[0], []).append(list(leaf))
    return groups


def _describe(leaves):
    return "; ".join(f"{leaf[0]} {leaf[1]} {leaf[2]}" for leaf in leaves)


def merge_signature(table_sig, file_sig, where):
    """Check one file's column encodings against the table and return the table's new signature.

    Columns are compared whole: a column is the same only if all its leaves (one for a
    scalar, several levels for a nested LIST) have the same paths and physical and
    logical types. A file may lack columns the table has (QuestDB added or dropped a
    column; Databricks reads the missing ones as NULL) and may bring new ones (the
    caller adds them to the table). A column present in both with any difference stops
    the sync: the file is not registered.
    """
    if table_sig is None:
        return [list(c) for c in file_sig]
    known = _by_column(table_sig)
    merged = [list(c) for c in table_sig]
    for column, leaves in _by_column(file_sig).items():
        mine = known.get(column)
        if mine is None:
            merged.extend(leaves)
        elif mine != leaves:
            raise SyncError(
                f"{where}: column {column!r} is stored as [{_describe(leaves)}], but the table's other "
                f"files use [{_describe(mine)}]. Mixed encodings of one column cannot be registered in "
                "one table (for example QuestDB arrays as raw binary in some files and as Parquet LIST "
                "in others).")
    return merged


def timestamp_text(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def timestamp_literal(dt):
    """A TIMESTAMP literal in UTC, whatever the session time zone."""
    return f"TIMESTAMP '{timestamp_text(dt)}+00:00'"


def create_table_sql(name, columns, location, table_dir_name):
    cols = ",\n  ".join(f"{quote_ident(c.name)} {c.sql_type}" for c in columns)
    props = {
        "partitionMetadataEnabled": "true",
        MARKER: MARKER_VALUE,
        PROP_TABLE_DIR: table_dir_name,
    }
    props_sql = ",\n  ".join(f"{string_literal(k)} = {string_literal(v)}" for k, v in props.items())
    return (f"CREATE TABLE {name} (\n  {cols},\n  {quote_ident(PARTITION_COL)} TIMESTAMP,\n"
            f"  {quote_ident(BASE_COL)} STRING\n)\nUSING PARQUET\n"
            f"PARTITIONED BY ({quote_ident(PARTITION_COL)}, {quote_ident(BASE_COL)})\n"
            f"LOCATION {string_literal(location)}\nTBLPROPERTIES (\n  {props_sql}\n)")


def add_partitions_sql(name, to_add, chunk=CHUNK):
    out = []
    for i in range(0, len(to_add), chunk):
        specs = " ".join(
            f"PARTITION ({quote_ident(PARTITION_COL)} = {timestamp_literal(w.start)}, "
            f"{quote_ident(BASE_COL)} = {string_literal(w.base)}) LOCATION {string_literal(w.uri)}"
            for w in to_add[i:i + chunk])
        out.append(f"ALTER TABLE {name} ADD IF NOT EXISTS {specs}")
    return out


def drop_partitions_sql(name, to_drop, chunk=CHUNK):
    """Drop by base folder alone: it names exactly one registration, and no file is opened."""
    out = []
    for i in range(0, len(to_drop), chunk):
        specs = ", ".join(f"PARTITION ({quote_ident(BASE_COL)} = {string_literal(b)})"
                          for b in to_drop[i:i + chunk])
        out.append(f"ALTER TABLE {name} DROP IF EXISTS {specs}")
    return out


def add_columns_sql(name, columns):
    cols = ", ".join(f"{quote_ident(c.name)} {c.sql_type}" for c in columns)
    return f"ALTER TABLE {name} ADD COLUMNS ({cols})"


def set_properties_sql(name, props):
    body = ", ".join(f"{string_literal(k)} = {string_literal(v)}" for k, v in props.items())
    return f"ALTER TABLE {name} SET TBLPROPERTIES ({body})"


def ns_view_sql(view, table, ns_columns):
    """A view exposing nanosecond columns as TIMESTAMP (floored to micros) next to the exact value.

    `(ns - pmod(ns, 1000)) DIV 1000` is an exact floor for negative values too, where
    `ns DIV 1000` alone would truncate toward zero; going through a DOUBLE would lose
    precision at nanosecond epoch magnitudes.
    """
    except_ = ", ".join(quote_ident(c) for c in ns_columns)
    conv = ", ".join(f"timestamp_micros(({quote_ident(c)} - pmod({quote_ident(c)}, 1000)) DIV 1000) "
                     f"AS {quote_ident(c)}, {quote_ident(c)} AS {quote_ident(c + '_ns')}"
                     for c in ns_columns)
    return f"CREATE OR REPLACE VIEW {view} AS SELECT * EXCEPT ({except_}), {conv} FROM {table}"


# Sync

class Context:
    def __init__(self, args, store, dbx):
        self.args = args
        self.store = store
        self.root_uri = store.root_uri()
        self.dbx = dbx
        self.stale = []
        self._fs = None

    def fs(self):
        if self._fs is None:
            from parquet_footer import open_filesystem

            self._fs = open_filesystem(self.store, aws_profile=self.args.aws_profile,
                                       gcs_anonymous=self.args.gcs_anonymous)
        return self._fs

    def object_exists(self, folder):
        """Whether `<folder>/data.parquet` (relative to the cold storage root) still exists."""
        from parquet_footer import object_exists

        fs, path_of = self.fs()
        return object_exists(fs, path_of(f"{folder}/data.parquet"))

    def run(self, statements):
        for s in statements:
            if self.args.dry_run:
                print(f"    [dry-run] {s};")
            else:
                self.dbx.execute(s)


def check_files(ctx, to_add, table_sig):
    """Read the footer of every file to add; return (new signature, columns of the first file, new columns)."""
    from parquet_footer import columns_of, physical_signature, read_footer

    fs, path_of = ctx.fs()
    sig, first_cols, extra = table_sig, None, []
    for w in to_add:
        md = read_footer(fs, path_of(w.path))
        before = {c[0] for c in sig} if sig is not None else None
        sig = merge_signature(sig, physical_signature(md), w.uri)
        cols = columns_of(md)
        if first_cols is None:
            first_cols = cols
        if before is not None:
            new_top = {leaf.split(".", 1)[0] for leaf in {c[0] for c in sig} - before}
            known = {c.name for c in extra}
            extra.extend(c for c in cols if c.name in new_top and c.name not in known)
    return sig, first_cols, extra


def ns_columns_from_signature(sig):
    """Top-level columns stored as INT64 TIMESTAMP(NANOS), which Databricks sees as BIGINT."""
    out = []
    for path, physical, logical in sig or []:
        if "." in path or physical != "INT64" or logical == "None":
            continue
        meta = json.loads(logical)
        if meta.get("Type") == "Timestamp" and meta.get("timeUnit") == "nanoseconds":
            out.append(path)
    return out


def view_statements(ctx, name, qname, sig, force):
    """CREATE OR REPLACE VIEW <table>_ts when the table has nanosecond columns.

    Created on table creation and when columns are added (a view fixes its column
    list when it is created), and whenever it is missing, which a REST call checks
    without compute.
    """
    a = ctx.args
    ns = ns_columns_from_signature(sig)
    if not a.ns_view or not ns:
        return []
    if not force and ctx.dbx.table(a.catalog, a.schema, name + VIEW_SUFFIX) is not None:
        return []
    return [ns_view_sql(full_name(a.catalog, a.schema, name + VIEW_SUFFIX), qname, ns)]


def sync_table(ctx, questdb_name, partitions=None):
    """Make one Databricks table match QuestDB. Returns a short status string."""
    a = ctx.args
    if partitions is None:
        partitions = fetch_cold_partitions(a.questdb, questdb_name)
    name = databricks_table_name(questdb_name)
    qname = full_name(a.catalog, a.schema, name)
    print(f"{questdb_name} -> {a.catalog}.{a.schema}.{name}: {summarize(partitions)}")

    wanted = wanted_partitions(partitions, ctx.root_uri)
    tdir = table_dir(partitions)
    info = ctx.dbx.table(a.catalog, a.schema, name)
    props = dict(info.properties or {}) if info else {}
    if info is not None:
        if props.get(MARKER) != MARKER_VALUE:
            raise SyncError(f"{a.catalog}.{a.schema}.{name} exists but was not created by this tool "
                            f"(no {MARKER} property); refusing to change it")
        if tdir and props.get(PROP_TABLE_DIR) != tdir:
            raise SyncError(f"{a.catalog}.{a.schema}.{name} registers QuestDB directory "
                            f"{props.get(PROP_TABLE_DIR)!r}, not {tdir!r}; run with --reconcile")

    if not wanted:
        if info is None:
            print("  no registrable partitions yet; nothing to create")
            return "skipped"
        if not a.allow_empty:
            raise SyncError("QuestDB reports no registrable partitions; refusing to empty the "
                            "Databricks table (a mistyped or recreated table looks like this). "
                            "Pass --allow-empty to sync anyway.")

    rebuild = a.rebuild and info is not None
    state = fingerprint(wanted)
    table_sig = None
    if info is not None and not rebuild and props.get(PROP_SCHEMA):
        table_sig = json.loads(props[PROP_SCHEMA])
    if info is not None and not rebuild and not a.full and props.get(PROP_STATE) == state:
        view = view_statements(ctx, name, qname, table_sig, force=False)
        if view:
            print(f"  partitions up to date; creating the missing view {name + VIEW_SUFFIX}")
            ctx.run(view)
            return "properties"
        print("  up to date (checked through the REST API, no compute used)")
        return "unchanged"

    registered = set()
    if info is not None and not rebuild:
        registered = parse_show_partitions(ctx.dbx.execute(f"SHOW PARTITIONS {qname}"))
    to_add, to_drop = plan(wanted, registered)
    stale = stale_bases(to_drop, lambda base: ctx.object_exists(f"{tdir or props.get(PROP_TABLE_DIR)}/{base}"))
    if stale:
        print(f"  WARNING: the catalog was stale for {len(stale)} partition(s) (e.g. {stale[0]}): "
              "Databricks still pointed at objects QuestDB had already deleted, so between QuestDB's "
              "change and this sync, queries saw outdated data for them (a moved partition read as "
              "empty; a dropped one kept its rows until the deletion). Run the sync well within "
              "QuestDB's cold.storage.gc.partition.grace.period.", file=sys.stderr)
        ctx.stale.append(name)
    sig, first_cols, extra = check_files(ctx, to_add, table_sig)

    statements = []
    creating = info is None or rebuild
    if rebuild:
        statements.append(f"DROP TABLE {qname}")
    if creating:
        statements.append(create_table_sql(qname, first_cols, f"{ctx.root_uri}{tdir}/", tdir))
        # Files after the first may bring columns the first file lacks.
        first = {c.name for c in first_cols}
        extra = [c for c in extra if c.name not in first]
    if extra:
        statements.append(add_columns_sql(qname, extra))
    statements += add_partitions_sql(qname, to_add)
    statements += drop_partitions_sql(qname, to_drop)
    props_update = {PROP_STATE: state}
    if sig is not None:
        props_update[PROP_SCHEMA] = json.dumps(sig, separators=(",", ":"))
    statements.append(set_properties_sql(qname, props_update))
    statements += view_statements(ctx, name, qname, sig, force=bool(creating or extra))

    print(f"  {'create' if creating else 'sync'}: +{len(to_add)} -{len(to_drop)} partitions"
          + (f", {len(extra)} new column(s)" if extra else ""))
    ctx.run(statements)
    if not a.dry_run:
        print("  done")
    return "changed" if (to_add or to_drop or creating or extra) else "properties"


def reconcile(ctx, qdb_tables):
    """Follow QuestDB renames and drops for every table this tool registered in the schema."""
    a = ctx.args
    tables = ctx.dbx.tables(a.catalog, a.schema)
    ours = [t for t in tables if (t.properties or {}).get(MARKER) == MARKER_VALUE]
    if not ours:
        return 0
    if not qdb_tables:
        print("reconcile: QuestDB returned no tables at all; treating nothing as dropped")
        return 0
    existing = {t.name for t in tables}
    failures = 0
    for t in ours:
        tdir = (t.properties or {}).get(PROP_TABLE_DIR)
        q = qdb_tables.get(tdir)
        old = full_name(a.catalog, a.schema, t.name)
        if q is None:
            if a.drop_missing:
                print(f"reconcile: {t.name}: QuestDB directory {tdir} is gone; dropping the Databricks "
                      "table (metadata only, files untouched)")
                ctx.run([f"DROP VIEW IF EXISTS {full_name(a.catalog, a.schema, t.name + VIEW_SUFFIX)}",
                         f"DROP TABLE {old}"])
            else:
                print(f"reconcile: {t.name}: QuestDB directory {tdir} is gone (dropped, or hidden by "
                      "permissions); pass --drop-missing to drop the Databricks table")
            continue
        expected = databricks_table_name(q.name)
        if expected == t.name:
            continue
        if expected in existing:
            print(f"reconcile: {t.name}: QuestDB renamed it to {q.name}, but {expected} already exists "
                  "in Databricks; leaving both alone", file=sys.stderr)
            failures += 1
            continue
        print(f"reconcile: {t.name} -> {expected} (QuestDB RENAME TABLE)")
        statements = [f"ALTER TABLE {old} RENAME TO {full_name(a.catalog, a.schema, expected)}"]
        if t.name + VIEW_SUFFIX in existing:
            statements.append(
                f"ALTER VIEW {full_name(a.catalog, a.schema, t.name + VIEW_SUFFIX)} RENAME TO "
                f"{full_name(a.catalog, a.schema, expected + VIEW_SUFFIX)}")
        try:
            ctx.run(statements)
        except SyncError as e:
            print(f"reconcile: {t.name}: {e}", file=sys.stderr)
            failures += 1
        existing.discard(t.name)
        existing.add(expected)
    return failures


def sync_all(ctx):
    a = ctx.args
    qdb_tables = fetch_tables(a.questdb)
    failures = reconcile(ctx, qdb_tables) if (a.reconcile or a.all_tables) else 0
    results = {}
    for q in sorted(qdb_tables.values(), key=lambda t: t.name):
        try:
            partitions = fetch_cold_partitions(a.questdb, q.name)
            if not partitions and ctx.dbx.table(a.catalog, a.schema, databricks_table_name(q.name)) is None:
                continue
            results[q.name] = sync_table(ctx, q.name, partitions)
        except SyncError as e:
            print(f"  FAILED: {e}", file=sys.stderr)
            results[q.name] = "failed"
            failures += 1
    counts = {}
    for r in results.values():
        counts[r] = counts.get(r, 0) + 1
    print(f"all tables: {', '.join(f'{n} {r}' for r, n in sorted(counts.items())) or 'nothing to sync'}")
    return failures


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    p.add_argument("--store", default=os.environ.get("QDB_COLD_STORE"),
                   help="QuestDB's cold.storage.object.store string, e.g. "
                        "'s3::bucket=my-bucket;root=cold;region=eu-west-1;' (default: $QDB_COLD_STORE). "
                        "Credentials in it are ignored.")
    p.add_argument("--questdb", default=os.environ.get("QDB_CLIENT_CONF"),
                   help="QWP connect string, e.g. 'wss::addr=host:9000;token=...;' (default: $QDB_CLIENT_CONF)")
    p.add_argument("--catalog", required=True, help="Unity Catalog catalog")
    p.add_argument("--schema", required=True, help="Unity Catalog schema; predictive optimization must be off")
    p.add_argument("--warehouse-id", default=os.environ.get("DATABRICKS_WAREHOUSE_ID"),
                   help="SQL warehouse for partition DDL (default: $DATABRICKS_WAREHOUSE_ID)")
    p.add_argument("--databricks-profile", help="profile in ~/.databrickscfg (default: SDK environment)")
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument("--table", help="QuestDB table to sync")
    what.add_argument("--all-tables", action="store_true",
                      help="reconcile, then sync every QuestDB table with cold partitions")
    p.add_argument("--reconcile", action="store_true",
                   help="follow QuestDB renames and drops before syncing (always on with --all-tables)")
    p.add_argument("--drop-missing", action="store_true",
                   help="drop Databricks tables whose QuestDB table is gone (metadata only)")
    p.add_argument("--dry-run", action="store_true", help="print the SQL, change nothing")
    p.add_argument("--allow-empty", action="store_true",
                   help="sync even when QuestDB reports no registrable partitions")
    p.add_argument("--rebuild", action="store_true",
                   help="drop the Databricks table (metadata only) and register it from scratch")
    p.add_argument("--full", action="store_true",
                   help="compare partitions even when the stored state matches QuestDB")
    p.add_argument("--verify-read-only", action="store_true",
                   help="before syncing, have Unity Catalog confirm it cannot write to the location")
    p.add_argument("--no-ns-view", dest="ns_view", action="store_false",
                   help=f"do not create <table>{VIEW_SUFFIX}, the view that exposes nanosecond columns "
                        "as TIMESTAMP (created by default for tables that have them)")
    p.add_argument("--aws-profile", help="AWS profile for reading Parquet footers on S3")
    p.add_argument("--gcs-anonymous", action="store_true",
                   help="read GCS without credentials (emulators such as fake-gcs-server)")
    args = p.parse_args(argv)
    for flag, value in (("--store", args.store), ("--questdb", args.questdb),
                        ("--warehouse-id", args.warehouse_id)):
        if not value:
            p.error(f"{flag} is required (or its environment variable)")
    return args


def main(argv=None):
    args = parse_args(argv)
    store = ColdStore.parse(args.store)
    if store.ignored_credentials:
        print(f"note: ignoring credential settings in --store ({', '.join(store.ignored_credentials)}); "
              "footers are read with this tool's own credentials")
    if store.service == "fs" and not args.dry_run:
        raise SystemExit("Unity Catalog external locations are cloud object storage only; a filesystem "
                         "store (fs::) cannot be registered in Databricks. --dry-run still shows the SQL.")
    dbx = Databricks(args.warehouse_id, profile=args.databricks_profile)
    po = dbx.predictive_optimization(args.catalog, args.schema)
    if po == "ENABLE":
        raise SystemExit(f"predictive optimization is enabled on {args.catalog}.{args.schema}. Disable it "
                         f"(ALTER SCHEMA {args.catalog}.{args.schema} DISABLE PREDICTIVE OPTIMIZATION) "
                         "so no maintenance ever runs over QuestDB's files.")
    if args.verify_read_only:
        loc = dbx.verify_read_only(store.root_uri())
        print(f"verified: Databricks cannot write to {store.root_uri()} (external location {loc})")
    ctx = Context(args, store, dbx)
    try:
        if args.all_tables:
            failures = sync_all(ctx)
        else:
            failures = 0
            if args.reconcile:
                failures += reconcile(ctx, fetch_tables(args.questdb))
            sync_table(ctx, args.table)
    except SyncError as e:
        print(f"FAILED: {e}", file=sys.stderr)
        failures = 1
    print(f"{dbx.statements} SQL statement(s) run on the warehouse")
    if failures:
        return 1
    if ctx.stale:
        # Synced now, but queries saw outdated data before: a distinct exit code (argparse
        # already uses 2 for usage errors) so cron monitoring notices.
        print(f"catalog was stale for: {', '.join(ctx.stale)} (exit code {EXIT_STALE})", file=sys.stderr)
        return EXIT_STALE
    return 0


if __name__ == "__main__":
    sys.exit(main())
