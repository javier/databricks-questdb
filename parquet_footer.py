"""Read Parquet footers from QuestDB's cold storage and map them to Databricks columns.

Only footers are read (the last few KB of each object), only for files a sync is about
to register, and always with the reader's own credentials: never the ones in
QuestDB's object store string. Read-only credentials are enough and recommended.
"""
import json
import os
from collections import namedtuple
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from questdb_cold import SyncError

Column = namedtuple("Column", ["name", "sql_type"])


def open_filesystem(store, aws_profile=None, gcs_anonymous=False):
    """A pyarrow filesystem that reads `store`, and a function mapping a partition path to its path in it."""
    root = store.root
    prefix = f"{root}/" if root else ""
    if store.service == "s3":
        import boto3

        session = boto3.Session(profile_name=aws_profile)
        creds = session.get_credentials()
        if creds is None:
            raise SystemExit("no AWS credentials found for reading Parquet footers "
                             "(set --aws-profile, AWS_PROFILE or the AWS_* variables)")
        creds = creds.get_frozen_credentials()
        region = store.get("region") or session.region_name
        endpoint = store.get("endpoint")
        fs = pafs.S3FileSystem(access_key=creds.access_key, secret_key=creds.secret_key,
                               session_token=creds.token, region=region,
                               endpoint_override=endpoint)
        bucket = store.params["bucket"]
        return fs, lambda p: f"{bucket}/{prefix}{p.lstrip('/')}"
    if store.service == "gcs":
        kwargs = {}
        endpoint = store.get("endpoint")
        if endpoint:
            u = urlparse(endpoint)
            kwargs.update(endpoint_override=u.netloc or u.path, scheme=u.scheme or "https")
        fs = pafs.GcsFileSystem(anonymous=gcs_anonymous, **kwargs)
        bucket = store.params["bucket"]
        return fs, lambda p: f"{bucket}/{prefix}{p.lstrip('/')}"
    if store.service == "azblob":
        kwargs = {}
        sas = os.environ.get("AZURE_STORAGE_SAS_TOKEN")
        key = os.environ.get("AZURE_STORAGE_ACCOUNT_KEY")
        if sas:
            kwargs["sas_token"] = "?" + sas.lstrip("?")
        elif key:
            kwargs["account_key"] = key
        endpoint = store.azure_custom_endpoint()
        if endpoint:
            u = urlparse(endpoint)
            kwargs.update(blob_storage_authority=u.netloc, blob_storage_scheme=u.scheme,
                          dfs_storage_authority=u.netloc, dfs_storage_scheme=u.scheme)
        fs = pafs.AzureFileSystem(account_name=store.params["account_name"], **kwargs)
        container = store.params["container"]
        return fs, lambda p: f"{container}/{prefix}{p.lstrip('/')}"
    fs = pafs.LocalFileSystem()
    return fs, lambda p: f"/{prefix}{p.lstrip('/')}"


def read_footer(fs, path):
    """The Parquet metadata of one object, reading only its footer."""
    try:
        return pq.read_metadata(path, filesystem=fs)
    except FileNotFoundError as e:
        raise SyncError(f"{path}: object not found; QuestDB may have moved or dropped the partition "
                        "since it was listed, so run the sync again") from e
    except OSError as e:
        raise SyncError(f"{path}: cannot read the Parquet footer: {e}") from e


def object_exists(fs, path):
    """True or False if the object store says so, None when it cannot tell (any other error)."""
    try:
        return fs.get_file_info(path).type != pafs.FileType.NotFound
    except Exception:  # permissions, network, throttling: unknown, never "missing"
        return None


def physical_signature(metadata):
    """Each leaf column's path, physical type and logical type, as stored in the file.

    Two files can be registered in one table only if these match exactly. Engines
    map the table schema onto each file by name, so a column whose encoding differs
    between files (QuestDB arrays as raw binary in one file and as a Parquet LIST in
    another, say) would fail or silently misread at query time.
    """
    schema = metadata.schema
    out = []
    for i in range(len(schema)):
        c = schema.column(i)
        logical = c.logical_type
        out.append([c.path, c.physical_type, logical.to_json() if logical is not None else "None"])
    return out


def signature_json(signature):
    return json.dumps(signature, separators=(",", ":"))


def _sql_type(t, name):
    """Databricks SQL type for an Arrow type read from a QuestDB cold storage file."""
    if pa.types.is_timestamp(t):
        if t.unit == "ns":
            # Databricks cannot read INT64 TIMESTAMP(NANOS) as TIMESTAMP ("Unsupported time
            # unit in Parquet TimestampType"), but reads it exactly as BIGINT nanoseconds.
            return "BIGINT"
        return "TIMESTAMP" if t.tz is not None else "TIMESTAMP_NTZ"
    if pa.types.is_boolean(t):
        return "BOOLEAN"
    if pa.types.is_int8(t):
        return "TINYINT"
    if pa.types.is_int16(t) or pa.types.is_uint8(t):
        return "SMALLINT"
    if pa.types.is_int32(t) or pa.types.is_uint16(t):
        return "INT"
    if pa.types.is_int64(t) or pa.types.is_uint32(t):
        return "BIGINT"
    if pa.types.is_uint64(t):
        return "DECIMAL(20,0)"
    if pa.types.is_float32(t):
        return "FLOAT"
    if pa.types.is_float64(t):
        return "DOUBLE"
    if pa.types.is_decimal(t):
        return f"DECIMAL({t.precision},{t.scale})"
    if pa.types.is_date32(t) or pa.types.is_date64(t):
        return "DATE"
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return "STRING"
    if (pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_binary_view(t)
            or pa.types.is_fixed_size_binary(t)):
        return "BINARY"
    if isinstance(t, pa.BaseExtensionType):
        # QuestDB UUID (FIXED_LEN_BYTE_ARRAY(16) + UUID) arrives as pyarrow's uuid
        # extension type; Databricks has no UUID type and reads it as BINARY.
        storage = t.storage_type
        if pa.types.is_fixed_size_binary(storage) or pa.types.is_binary(storage):
            return "BINARY"
        return _sql_type(storage, name)
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return f"ARRAY<{_sql_type(t.value_type, name)}>"
    raise SyncError(f"column {name!r} has Parquet type {t}, which this tool does not map yet")


def columns_of(metadata):
    """The Databricks columns of a QuestDB cold storage file, in file order."""
    schema = metadata.schema.to_arrow_schema()
    return [Column(f.name, _sql_type(f.type, f.name)) for f in schema]
