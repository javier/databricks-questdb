"""Unit tests: no QuestDB, no Databricks, no network."""
import uuid
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import questdb_to_databricks as q2d
from parquet_footer import columns_of, physical_signature
from questdb_cold import ColdPartition, ColdStore, SyncError, base_of

T8 = datetime(2026, 12, 15, 8, tzinfo=timezone.utc)
T9 = datetime(2026, 12, 15, 9, tzinfo=timezone.utc)


def cp(path, state="active", ts=T8):
    return ColdPartition(ts, state, 9, path)


# Stores and URIs

@pytest.mark.parametrize("conf, uri", [
    ("s3::bucket=b;root=cold;region=eu-west-1;", "s3://b/cold/"),
    ("s3::bucket=b;", "s3://b/"),
    ("gcs::bucket=qdb-cold;root=cold;endpoint=http://localhost:4443;token=dummy;", "gs://qdb-cold/cold/"),
    ("azblob::endpoint=https://acct.blob.core.windows.net;container=c;root=r;account_name=acct;",
     "abfss://c@acct.dfs.core.windows.net/r/"),
    ("azblob::endpoint=https://acct.blob.core.chinacloudapi.cn;container=c;root=r;account_name=acct;",
     "abfss://c@acct.dfs.core.chinacloudapi.cn/r/"),
    ("azblob::endpoint=http://127.0.0.1:10000/devstoreaccount1;container=qdb-cold;root=cold;"
     "account_name=devstoreaccount1;account_key=secret;",
     "abfss://qdb-cold@devstoreaccount1.dfs.core.windows.net/cold/"),
    ("fs::root=/mnt/cold/final;atomic_write_dir=/mnt/cold/scratch;", "file:///mnt/cold/final/"),
])
def test_root_uri(conf, uri):
    assert ColdStore.parse(conf).root_uri() == uri


def test_store_credentials_are_ignored():
    s = ColdStore.parse("s3::bucket=b;access_key_id=AK;secret_access_key=SK;")
    assert s.ignored_credentials == ["access_key_id", "secret_access_key"]
    assert "AK" not in s.root_uri()


def test_azure_custom_endpoint():
    s = ColdStore.parse("azblob::endpoint=http://127.0.0.1:10000/devstoreaccount1;container=c;"
                        "account_name=devstoreaccount1;")
    assert s.azure_custom_endpoint() == "http://127.0.0.1:10000/devstoreaccount1"
    s = ColdStore.parse("azblob::endpoint=https://acct.blob.core.windows.net;container=c;account_name=acct;")
    assert s.azure_custom_endpoint() is None


# QuestDB partitions

def test_base_of_both_layouts():
    assert base_of("t5s~35/1797292800000000000-9-0/data.parquet") == "1797292800000000000-9-0"
    assert base_of("t~1/year=2026/month=12/day=15/hour=08/data.parquet") == "year=2026/month=12/day=15/hour=08"
    with pytest.raises(SyncError):
        base_of("t~1/data.parquet")


def test_wanted_skips_non_durable_states():
    parts = [cp("t~1/1-9-0/data.parquet"), cp("t~1/2-9-0/data.parquet", "pending"),
             cp("t~1/3-9-0/data.parquet", "deleting"), cp("t~1/year=2026/hour=01/data.parquet", "live"),
             cp("t~1/year=2026/hour=02/data.parquet", "sealed")]
    wanted = q2d.wanted_partitions(parts, "s3://b/cold/")
    assert sorted(wanted) == ["1-9-0", "year=2026/hour=02"]
    assert wanted["1-9-0"].uri == "s3://b/cold/t~1/1-9-0/"
    assert wanted["year=2026/hour=02"].uri == "s3://b/cold/t~1/year=2026/hour=02/"


def test_unknown_state_stops():
    with pytest.raises(SyncError, match="unrecognised"):
        q2d.wanted_partitions([cp("t~1/1-9-0/data.parquet", "unknown")], "s3://b/")


def test_table_dir_must_be_unique():
    assert q2d.table_dir([cp("t~1/1-9-0/data.parquet")]) == "t~1"
    with pytest.raises(SyncError):
        q2d.table_dir([cp("t~1/1-9-0/data.parquet"), cp("u~2/1-9-0/data.parquet")])


def test_databricks_table_name():
    assert q2d.databricks_table_name("Trades") == "trades"
    assert q2d.databricks_table_name("fx-trades.v2") == "fx_trades_v2"
    assert q2d.databricks_table_name("1min") == "t_1min"


# Diff

def test_parse_show_partitions_with_slashes_in_base():
    rows = [["qdb_partition=2026-12-15 08:00:00/qdb_base=year=2026/month=12/day=15/hour=08"],
            ["qdb_partition=2026-12-15 09:00:00/qdb_base=1797314400000000000-9-0"]]
    assert q2d.parse_show_partitions(rows) == {"year=2026/month=12/day=15/hour=08",
                                               "1797314400000000000-9-0"}
    with pytest.raises(SyncError):
        q2d.parse_show_partitions([["year=2026"]])


def test_plan_covers_new_moved_and_dropped():
    wanted = q2d.wanted_partitions([cp("t~1/1-9-0/data.parquet"),          # unchanged
                                    cp("t~1/2-10-0/data.parquet", ts=T9),  # moved from 2-9-0
                                    cp("t~1/3-9-0/data.parquet")], "s3://b/")  # new
    to_add, to_drop = q2d.plan(wanted, {"1-9-0", "2-9-0", "4-9-0"})       # 4-9-0 dropped in QuestDB
    assert [w.base for w in to_add] == ["2-10-0", "3-9-0"]
    assert to_drop == ["2-9-0", "4-9-0"]


def test_stale_bases_are_the_ones_whose_object_is_gone():
    # 1-9-0: old base of a partition moved by a COMPACT just now. table_cold_partitions()
    # no longer lists it, but the object still exists until the grace period ends, so
    # an ordinary move must NOT be reported as stale.
    # 2-9-0: object already garbage collected. 3-9-0: the store could not tell (error).
    exists = {"1-9-0": True, "2-9-0": False, "3-9-0": None}.get
    assert q2d.stale_bases(["1-9-0", "2-9-0", "3-9-0"], exists) == ["2-9-0"]
    assert q2d.stale_bases([], exists) == []


def test_object_exists(tmp_path):
    import pyarrow.fs as pafs
    from parquet_footer import object_exists

    (tmp_path / "t~1" / "1-9-0").mkdir(parents=True)
    (tmp_path / "t~1" / "1-9-0" / "data.parquet").write_bytes(b"x")
    fs = pafs.LocalFileSystem()
    assert object_exists(fs, f"{tmp_path}/t~1/1-9-0/data.parquet") is True
    assert object_exists(fs, f"{tmp_path}/t~1/2-9-0/data.parquet") is False

    class Broken:
        def get_file_info(self, path):
            raise OSError("AccessDenied")

    assert object_exists(Broken(), "b/t~1/1-9-0/data.parquet") is None


def test_fingerprint_changes_with_any_partition():
    a = q2d.wanted_partitions([cp("t~1/1-9-0/data.parquet")], "s3://b/")
    b = q2d.wanted_partitions([cp("t~1/1-10-0/data.parquet")], "s3://b/")
    assert q2d.fingerprint(a) == q2d.fingerprint(dict(a))
    assert q2d.fingerprint(a) != q2d.fingerprint(b)
    assert q2d.fingerprint({}) == q2d.fingerprint({})


# SQL

def test_add_and_drop_sql():
    wanted = q2d.wanted_partitions([cp("t~1/year=2026/month=12/day=15/hour=08/data.parquet", "sealed")],
                                   "s3://b/cold/")
    [add] = q2d.add_partitions_sql("`c`.`s`.`t`", list(wanted.values()))
    assert add == ("ALTER TABLE `c`.`s`.`t` ADD IF NOT EXISTS PARTITION (`qdb_partition` = "
                   "TIMESTAMP '2026-12-15 08:00:00+00:00', `qdb_base` = 'year=2026/month=12/day=15/hour=08') "
                   "LOCATION 's3://b/cold/t~1/year=2026/month=12/day=15/hour=08/'")
    [drop] = q2d.drop_partitions_sql("`c`.`s`.`t`", ["a", "b"])
    assert drop == "ALTER TABLE `c`.`s`.`t` DROP IF EXISTS PARTITION (`qdb_base` = 'a'), PARTITION (`qdb_base` = 'b')"


def test_sql_is_chunked():
    many = [q2d.Wanted(f"{i}-9-0", T8, f"s3://b/t~1/{i}-9-0/", "") for i in range(250)]
    assert len(q2d.add_partitions_sql("t", many)) == 3
    assert len(q2d.drop_partitions_sql("t", [w.base for w in many])) == 3


def test_literals_are_escaped():
    from databricks_uc import quote_ident, string_literal

    assert string_literal("it's a \\ path") == "'it\\'s a \\\\ path'"
    assert quote_ident("we`ird") == "`we``ird`"


def test_create_table_sql():
    from parquet_footer import Column

    sql = q2d.create_table_sql("`c`.`s`.`t`", [Column("ts", "BIGINT"), Column("px", "DOUBLE")],
                               "s3://b/cold/t~1/", "t~1")
    assert "PARTITIONED BY (`qdb_partition`, `qdb_base`)" in sql
    assert "'partitionMetadataEnabled' = 'true'" in sql
    assert "'questdb.table-dir' = 't~1'" in sql
    assert "LOCATION 's3://b/cold/t~1/'" in sql


def test_ns_view_sql():
    sql = q2d.ns_view_sql("`c`.`s`.`t_ts`", "`c`.`s`.`t`", ["ts"])
    assert sql == ("CREATE OR REPLACE VIEW `c`.`s`.`t_ts` AS SELECT * EXCEPT (`ts`), "
                   "timestamp_micros((`ts` - pmod(`ts`, 1000)) DIV 1000) AS `ts`, `ts` AS `ts_ns` "
                   "FROM `c`.`s`.`t`")


# Parquet types and signatures

@pytest.fixture
def questdb_like(tmp_path):
    """Parquet shaped like QuestDB cold storage: ns timestamp, uuid, arrays both ways."""
    ids = [uuid.uuid4().bytes for _ in range(2)]
    t = pa.table({
        "ts": pa.array([1797295868975219000, 1797295968975219000], pa.timestamp("ns", tz="UTC")),
        "sym": pa.array(["A", "B"]),
        "px": pa.array([1.0, 2.0]),
        "id": pa.array(ids, pa.uuid()),
        "raw": pa.array([b"\x02\x00", b"\x02\x00"], pa.binary()),
        "book": pa.array([[[1.0, 2.0]], [[3.0]]], pa.list_(pa.list_(pa.float64()))),
        "n": pa.array([1, 2], pa.int32()),
        "us": pa.array([1, 2], pa.timestamp("us", tz="UTC")),
    })
    path = tmp_path / "data.parquet"
    pq.write_table(t, path)
    return pq.read_metadata(path)


def test_column_mapping(questdb_like):
    cols = dict(columns_of(questdb_like))
    assert cols == {"ts": "BIGINT", "sym": "STRING", "px": "DOUBLE", "id": "BINARY", "raw": "BINARY",
                    "book": "ARRAY<ARRAY<DOUBLE>>", "n": "INT", "us": "TIMESTAMP"}
    assert q2d.ns_columns_from_signature(physical_signature(questdb_like)) == ["ts"]
    assert q2d.ns_columns_from_signature(None) == []


def test_signature_merge(questdb_like):
    sig = physical_signature(questdb_like)
    assert q2d.merge_signature(None, sig, "f") == sig
    assert q2d.merge_signature(sig, sig[:-1], "f") == sig            # file lacks a column: fine
    grown = q2d.merge_signature(sig[:-1], sig, "f")                     # file brings a column
    assert [c[0] for c in grown] == [c[0] for c in sig]
    other = [list(c) for c in sig]
    raw_book = next(c for c in other if c[0].startswith("book"))
    raw_book[:] = ["book", "BYTE_ARRAY", "None"]                        # arrays as raw binary
    with pytest.raises(SyncError, match="Mixed encodings"):
        q2d.merge_signature(sig, other, "f")
    with pytest.raises(SyncError, match="Mixed encodings"):
        q2d.merge_signature(other, sig, "f")
