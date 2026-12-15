"""Integration tests against live QuestDB servers and their object stores. No Databricks.

They run only with QDB_IT=1, against a test environment of QuestDB Enterprise
servers whose cold storage is on S3, a local filesystem, Azurite and
fake-gcs-server (see "Integration tests" in the README for the layout). Each case
lists a table's cold partitions over QWP and reads every footer the way a first
sync would, then checks the Databricks columns it would create.

Environment:
  QDB_IT=1               enable these tests
  QDB_IT_DIR             test environment folder: fsstore/cold (the filesystem
                         store) and azurite_ro.sas (a read+list SAS for Azurite)
  QDB_IT_S3_BUCKET       bucket holding the S3 servers' roots cold/ and cold421/;
                         the S3 cases are skipped without it
  QDB_IT_S3_REGION       its region (default eu-west-1)
  QDB_IT_AWS_PROFILE     AWS profile for reading it (default: the AWS default chain)
"""
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

import questdb_to_databricks as q2d
from questdb_cold import ColdStore, SyncError, fetch_cold_partitions

pytestmark = pytest.mark.skipif(os.environ.get("QDB_IT") != "1", reason="set QDB_IT=1 to run")

TEST_ENV = Path(os.environ.get("QDB_IT_DIR", "qdb-cold-test")).expanduser()
S3_BUCKET = os.environ.get("QDB_IT_S3_BUCKET")
S3_REGION = os.environ.get("QDB_IT_S3_REGION", "eu-west-1")
AZ = ("azblob::endpoint=http://127.0.0.1:10000/devstoreaccount1;container=qdb-cold;root=cold;"
      "account_name=devstoreaccount1;")
GCS = "gcs::bucket=qdb-cold;root=cold;endpoint=http://localhost:4443;"
FS = f"fs::root={TEST_ENV.resolve()}/fsstore/cold;"

NS_TABLE = {"ts": "BIGINT", "sym": "STRING", "px": "DOUBLE", "id": "BINARY"}
needs_s3 = pytest.mark.skipif(not S3_BUCKET, reason="set QDB_IT_S3_BUCKET for the S3 cases")


def s3(root):
    return f"s3::bucket={S3_BUCKET};root={root};region={S3_REGION};"


CASES = [
    # (port, store, table, expected columns subset)
    pytest.param(19000, s3("cold"), "t5s", {**NS_TABLE, "book": "BINARY"}, marks=needs_s3, id="t5s"),
    pytest.param(29000, s3("cold421"), "t4arr", {**NS_TABLE, "book": "BINARY"}, marks=needs_s3, id="t4arr"),
    pytest.param(29000, s3("cold421"), "t4arr2", {**NS_TABLE, "book": "ARRAY<ARRAY<DOUBLE>>"},
                 marks=needs_s3, id="t4arr2"),
    pytest.param(39000, FS, "tfsns", NS_TABLE, id="tfsns"),
    pytest.param(39000, FS, "tsub", {"ts": "TIMESTAMP"}, id="tsub"),  # PARTITION BY 15 MINUTES
    pytest.param(49000, AZ, "tazns", NS_TABLE, id="tazns"),
    pytest.param(59000, GCS, "tgcsns", NS_TABLE, id="tgcsns"),
]


def context(store_conf):
    if store_conf.startswith("azblob"):
        sas = (TEST_ENV / "azurite_ro.sas").read_text().strip()
        os.environ["AZURE_STORAGE_SAS_TOKEN"] = sas
    args = SimpleNamespace(aws_profile=os.environ.get("QDB_IT_AWS_PROFILE"),
                           gcs_anonymous=store_conf.startswith("gcs"))
    return q2d.Context(args, ColdStore.parse(store_conf), dbx=None)


def conf(port):
    return f"ws::addr=localhost:{port};username=admin;password=quest;"


@pytest.mark.parametrize("port, store, table, expected", CASES)
def test_first_sync_reads_every_footer(port, store, table, expected):
    ctx = context(store)
    partitions = fetch_cold_partitions(conf(port), table)
    wanted = q2d.wanted_partitions(partitions, ctx.root_uri)
    assert wanted, f"{table} has no registrable partitions"
    sig, cols, extra = q2d.check_files(ctx, list(wanted.values()), None)
    got = dict(cols)
    for name, sql_type in expected.items():
        assert got.get(name) == sql_type, f"{table}.{name}: {got.get(name)} != {sql_type}"
    assert ("ts" in q2d.ns_columns_from_signature(sig)) == (expected.get("ts") == "BIGINT")


def test_sub_hour_partitions_keep_their_own_start():
    ctx = context(FS)
    wanted = q2d.wanted_partitions(fetch_cold_partitions(conf(39000), "tsub"), ctx.root_uri)
    starts = sorted(w.start for w in wanted.values())
    assert len(set(starts)) == len(starts)
    assert {s.minute for s in starts} == {0, 15, 30, 45}


def test_mixed_array_encodings_are_refused():
    ctx = context(FS)
    wanted = q2d.wanted_partitions(fetch_cold_partitions(conf(39000), "tfsarr"), ctx.root_uri)
    with pytest.raises(SyncError, match="Mixed encodings"):
        q2d.check_files(ctx, list(wanted.values()), None)
