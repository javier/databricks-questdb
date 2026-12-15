"""The Databricks side: Unity Catalog REST calls (no compute) and SQL on a SQL warehouse.

Authentication follows the Databricks SDK's unified rules: DATABRICKS_HOST plus
DATABRICKS_TOKEN, or a profile in ~/.databrickscfg (--databricks-profile). Tokens are
never taken from the command line.
"""
import time

from questdb_cold import SyncError

TERMINAL_STATES = ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED")


def quote_ident(name):
    """A Databricks identifier in backticks."""
    return "`" + name.replace("`", "``") + "`"


def full_name(catalog, schema, table):
    return ".".join(quote_ident(p) for p in (catalog, schema, table))


def string_literal(value):
    """A Databricks SQL string literal. Backslash is an escape character in Spark SQL."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


class Databricks:
    def __init__(self, warehouse_id, profile=None, client=None):
        if client is None:
            from databricks.sdk import WorkspaceClient

            client = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
        self.w = client
        self.warehouse_id = warehouse_id
        self.statements = 0

    # Unity Catalog REST: metadata only, no warehouse, no compute.

    def table(self, catalog, schema, name):
        """The table's TableInfo, or None if it does not exist."""
        from databricks.sdk.errors import NotFound

        try:
            return self.w.tables.get(f"{catalog}.{schema}.{name}")
        except NotFound:
            return None

    def tables(self, catalog, schema):
        return list(self.w.tables.list(catalog, schema))

    def predictive_optimization(self, catalog, schema):
        """The schema's effective predictive optimization flag, e.g. 'ENABLE' or 'DISABLE'."""
        info = self.w.schemas.get(f"{catalog}.{schema}")
        flag = info.effective_predictive_optimization_flag
        value = getattr(flag, "value", None) if flag else None
        return getattr(value, "value", value)

    def verify_read_only(self, uri):
        """Fail unless Unity Catalog's own write test against `uri`'s external location fails.

        validate-storage-credentials runs in the Databricks control plane (no compute).
        It writes a temporary object at the location's root and deletes it again if it
        can, so it only touches the bucket when the setup is already unsafe.
        """
        locations = [loc for loc in self.w.external_locations.list()
                     if loc.url and uri.startswith(loc.url.rstrip("/") + "/")]
        if not locations:
            raise SystemExit(f"no Unity Catalog external location covers {uri}")
        loc = max(locations, key=lambda loc: len(loc.url))
        result = self.w.storage_credentials.validate(
            storage_credential_name=loc.credential_name, external_location_name=loc.name, read_only=False)
        outcome = {}
        for r in result.results or []:
            op = getattr(r.operation, "value", r.operation)
            outcome[op] = getattr(r.result, "value", r.result)
        if outcome.get("WRITE") != "FAIL" or outcome.get("READ") != "PASS":
            raise SystemExit(f"external location {loc.name} ({loc.url}) is not read-only for Databricks: "
                             f"validation gave {outcome}. Remove write and delete permissions from "
                             f"its credential {loc.credential_name} before syncing.")
        return loc.name

    # SQL on the warehouse: needs compute.

    def execute(self, statement):
        """Run one statement and return its rows (lists of strings)."""
        from databricks.sdk.service.sql import (Disposition, ExecuteStatementRequestOnWaitTimeout,
                                                Format)

        self.statements += 1
        resp = self.w.statement_execution.execute_statement(
            statement=statement, warehouse_id=self.warehouse_id, wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
            disposition=Disposition.INLINE, format=Format.JSON_ARRAY)
        while _state(resp) not in TERMINAL_STATES:
            time.sleep(2)
            resp = self.w.statement_execution.get_statement(resp.statement_id)
        if _state(resp) != "SUCCEEDED":
            err = resp.status.error
            message = err.message if err and err.message else _state(resp)
            raise SyncError(f"Databricks statement failed: {message}\n  statement: {_short(statement)}")
        rows = list(resp.result.data_array or []) if resp.result else []
        chunk = resp.result.next_chunk_index if resp.result else None
        while chunk is not None:
            data = self.w.statement_execution.get_statement_result_chunk_n(resp.statement_id, chunk)
            rows.extend(data.data_array or [])
            chunk = data.next_chunk_index
        return rows


def _state(resp):
    state = resp.status.state
    return getattr(state, "value", state)


def _short(statement, limit=400):
    return statement if len(statement) <= limit else statement[:limit] + " ..."
