"""Ask QuestDB which Parquet object currently holds each cold storage partition.

Adapted from iceberg-questdb (python/questdb_cold.py); keep the two in step when
QuestDB's cold storage changes.

QuestDB Enterprise cold storage does not keep a stable path per partition. From
QuestDB Enterprise 5.0 every uploaded version of a partition (a "base") lives under
a key of its own, `<table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet`,
and a re-upload or a compaction of late rows moves the partition to a new key while
the old one is garbage collected after a grace period. Partitions uploaded by
earlier releases keep their Hive-style keys (`<table~id>/year=.../data.parquet`).
Listing the bucket would therefore also return objects that are not durable yet or
are about to be deleted.

The source of truth is `table_cold_partitions()`, queried here over QWP (the QuestDB
WebSocket protocol, `ws::`/`wss::` connect strings). It returns one row per
partition with its current object, relative to the cold storage root.
"""
from collections import namedtuple
from datetime import datetime, timezone
from urllib.parse import urlparse

ColdPartition = namedtuple("ColdPartition", ["timestamp", "state", "seq_txn", "path"])
QuestDbTable = namedtuple("QuestDbTable", ["name", "directory", "partition_by", "designated_timestamp"])

# States whose object is durable and is the one QuestDB serves or will serve.
# `active` is QuestDB Enterprise 5.0+; `sealed` is the 4.x name for a partition
# that can no longer change.
REGISTERED_STATES = frozenset({"active", "sealed"})
# Not registered: `pending` is not durable yet, and `deleting` means the partition
# has no live object any more (dropped or expired), so its registration goes.
# `live` (4.x only) is uploaded but not sealed: 4.x re-uploads such a partition to
# the same key, which a sync cannot detect, so it is registered once sealed.
SKIPPED_STATES = frozenset({"pending", "deleting", "live"})


def sql_string_literal(value):
    """Quote a value as a QuestDB SQL string literal.

    table_cold_partitions() only accepts a constant: a bind parameter is refused
    ("expected: STRING constant"), so the table name is inlined.
    """
    return "'" + value.replace("'", "''") + "'"


def _connect(conf):
    import questdb  # imported lazily so the pure helpers work without the client

    return questdb, questdb.connect(conf)


def _utc(ts):
    """A partition timestamp from QuestDB as an aware UTC datetime."""
    ts = ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
    if not isinstance(ts, datetime):
        raise ValueError(f"unexpected partition timestamp {ts!r}")
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def fetch_cold_partitions(conf, table):
    """Rows of table_cold_partitions(table), queried over QWP."""
    sql = ("SELECT timestamp, state, seq_txn, partition_path "
           f"FROM table_cold_partitions({sql_string_literal(table)})")
    questdb, conn = _connect(conf)
    try:
        with conn as db:
            df = db.query(sql).to_pandas()
    except questdb.QuestDBError as e:
        hint = ("\nIf the table was renamed or dropped in QuestDB, run with --reconcile to follow it."
                if "does not exist" in str(e) else "")
        raise SyncError(f"QuestDB query failed for table {table!r}: {e}{hint}") from e
    return [ColdPartition(_utc(ts), str(state), seq_txn, str(path))
            for ts, state, seq_txn, path in df.itertuples(index=False, name=None)]


def fetch_tables(conf):
    """Every table QuestDB knows, keyed by its directory (which survives RENAME TABLE)."""
    questdb, conn = _connect(conf)
    try:
        with conn as db:
            df = db.query("SELECT table_name, directoryName, partitionBy, designatedTimestamp "
                          "FROM tables()").to_pandas()
    except questdb.QuestDBError as e:
        raise SyncError(f"QuestDB query failed listing tables: {e}") from e
    return {str(d): QuestDbTable(str(n), str(d), str(p), None if ts is None else str(ts))
            for n, d, p, ts in df.itertuples(index=False, name=None)}


class SyncError(Exception):
    """A problem that stops the sync of one table without changing it."""


def check_states(partitions):
    """Fail on any state this tool does not know.

    An unknown state (for example `unknown`, or a state added by a later release)
    stops the sync instead of guessing, since guessing wrong would register a file
    QuestDB may delete, or drop one it still serves.
    """
    unknown = sorted({p.state for p in partitions} - REGISTERED_STATES - SKIPPED_STATES)
    if unknown:
        raise SyncError(f"table_cold_partitions() returned unrecognised state(s) {unknown}; "
                        "refusing to sync. Upgrade this tool for your QuestDB release.")


def table_dir_of(partition_path):
    """`fx_trades~701` from `fx_trades~701/1797292800000000000-9-0/data.parquet`."""
    return partition_path.lstrip("/").split("/", 1)[0]


def base_of(partition_path):
    """The partition's folder relative to the table directory.

    `1797292800000000000-9-0` for a QuestDB Enterprise 5.0+ base, or
    `year=2026/month=12/day=15/hour=08` for a Hive-style key. It names one version
    of one partition, so it identifies the registration.
    """
    parts = partition_path.strip("/").split("/")
    if len(parts) < 3 or not parts[-1].endswith(".parquet"):
        raise SyncError(f"unexpected cold storage key {partition_path!r}; expected "
                        "<table~id>/<partition folder>/data.parquet")
    return "/".join(parts[1:-1])


def summarize(partitions):
    """Count of partitions per state, for logging."""
    counts = {}
    for p in partitions:
        counts[p.state] = counts.get(p.state, 0) + 1
    return ", ".join(f"{n} {s}" for s, n in sorted(counts.items())) or "no cold partitions"


# Settings of a QuestDB object store string that are credentials. The tool never uses
# them: it reads with credentials of its own (ideally read-only), so copying QuestDB's
# string, secrets and all, never hands its write access to another program.
CREDENTIAL_KEYS = frozenset({"access_key_id", "secret_access_key", "session_token", "account_key",
                             "sas_token", "credential", "credential_path", "token", "client_secret"})

AZURE_DEFAULT_SUFFIX = "core.windows.net"


def parse_object_store(conf):
    """Split a QuestDB object store string, `service::key=value;key=value;`, into (service, params).

    The same format as `cold.storage.object.store` in server.conf; `;;` is a literal `;`.
    """
    service, sep, rest = conf.strip().partition("::")
    if not sep or not service:
        raise SystemExit(f"--store must look like QuestDB's cold.storage.object.store, e.g. "
                         f"'s3::bucket=my-bucket;root=cold;region=eu-west-1;', got {conf!r}")
    params, key, buf, i = {}, None, [], 0
    while i < len(rest):
        c = rest[i]
        if key is None and c == "=":
            key, buf = "".join(buf).strip(), []
        elif c == ";" and rest[i + 1:i + 2] == ";" and key is not None:
            buf.append(";")
            i += 1
        elif c == ";":
            if key is not None:
                params[key] = "".join(buf)
            key, buf = None, []
        else:
            buf.append(c)
        i += 1
    if key is not None:
        params[key] = "".join(buf)
    return service.strip().lower(), params


class ColdStore:
    """Where QuestDB keeps cold storage: one of its object stores, as engines address it.

    Built from QuestDB's own `cold.storage.object.store` string, so the tool supports
    exactly the backends QuestDB does: s3, azblob (Azure Blob Storage), gcs (Google
    Cloud Storage) and fs (a filesystem, usually an NFS mount). Every object is
    `root_uri() + partition_path`. Credential settings in the string are ignored.
    """

    SERVICES = ("s3", "azblob", "gcs", "fs")

    def __init__(self, service, params):
        if service not in self.SERVICES:
            raise SystemExit(f"unsupported object store {service!r}; QuestDB cold storage uses one of "
                             f"{', '.join(self.SERVICES)}")
        self.service = service
        self.params = dict(params)
        self.ignored_credentials = sorted(k for k in self.params if k in CREDENTIAL_KEYS)
        required = {"s3": ("bucket",), "gcs": ("bucket",), "azblob": ("container", "account_name"),
                    "fs": ("root",)}[service]
        missing = [k for k in required if not self.params.get(k)]
        if missing:
            raise SystemExit(f"{service} object store string is missing {', '.join(missing)}")
        if service == "fs" and not self.params["root"].startswith("/"):
            raise SystemExit(f"fs object store root must be an absolute path, got {self.params['root']!r}")

    @classmethod
    def parse(cls, conf):
        return cls(*parse_object_store(conf))

    def get(self, key):
        value = self.params.get(key)
        return value if value else None

    @property
    def root(self):
        return (self.get("root") or "").strip("/")

    def azure_account_host(self, kind="dfs"):
        """`<account>.<kind>.<suffix>`: the host in abfss:// (dfs) and wasbs:// (blob) URIs.

        The suffix comes from QuestDB's endpoint for Azure's own clouds
        (`https://acct.blob.core.windows.net` -> core.windows.net); any other endpoint
        (an emulator, a private link) keeps the public suffix.
        """
        account = self.params["account_name"]
        host = urlparse(self.get("endpoint") or "").hostname or ""
        prefix = f"{account}.blob."
        suffix = host[len(prefix):] if host.startswith(prefix) else AZURE_DEFAULT_SUFFIX
        return f"{account}.{kind}.{suffix}"

    def azure_custom_endpoint(self):
        """QuestDB's Azure endpoint when it is not the account's public one, else None."""
        endpoint = self.get("endpoint")
        if not endpoint:
            return None
        host = urlparse(endpoint).hostname or ""
        return None if host == self.azure_account_host("blob") else endpoint.rstrip("/")

    def root_uri(self):
        """URI of the cold storage root as Databricks addresses it, with a trailing slash.

        s3://bucket/root/, gs://bucket/root/, abfss://container@account.dfs.<suffix>/root/
        (ADLS Gen2, the form Unity Catalog external locations use on Azure), or
        file:///root/ for a filesystem.
        """
        root = self.root
        if self.service == "fs":
            return f"file:///{root}/"
        if self.service == "s3":
            base = f"s3://{self.params['bucket']}/"
        elif self.service == "gcs":
            base = f"gs://{self.params['bucket']}/"
        else:
            base = f"abfss://{self.params['container']}@{self.azure_account_host()}/"
        return base + (f"{root}/" if root else "")

    def __str__(self):
        return self.root_uri()
