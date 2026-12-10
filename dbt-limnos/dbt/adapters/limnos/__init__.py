"""dbt-limnos (prototype): run a dbt project from outside Limnos through its gateway.

dbt-duckdb generates the SQL, as it does for the dbt workers; this adapter sends it over Arrow Flight SQL
(ADBC) with a personal or project CI token, so the gateway checks every statement against the token's
grants and logs it. The profile:

    my_project:
      target: lake
      outputs:
        lake:
          type: limnos
          uri: grpc+tls://lake.example.com:443
          token: "{{ env_var('LIMNOS_TOKEN') }}"
          tls_root_certs: ca.pem   # optional: a CA file, for a private CA
          pool: bi                 # optional: a gateway pool other than the default (Helm's quack.pools)
          database: lake
          schema: analytics
          threads: 4

The gateway may spread a run's models over several Quack servers. It keeps each model on one server from its
BEGIN to its COMMIT or ROLLBACK, keyed on this connection and the node_id in dbt's query comment, so the
adapter needs that comment (dbt's default query-comment) and refuses Python models and models outside the
lake database: a table in one server's local database is invisible to the others.
"""
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import adbc_driver_flightsql.dbapi as flightsql
import duckdb
from dbt.adapters.base import AdapterPlugin
from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments import Environment
from dbt.adapters.duckdb.impl import DuckDBAdapter
from dbt.adapters.exceptions import FailedToConnectError
from dbt_common.exceptions import DbtRuntimeError

from dbt.include import limnos


@dataclass
class LimnosCredentials(DuckDBCredentials):
    uri: str = ""
    token: str = ""
    tls_root_certs: Optional[str] = None  # path to a CA certificate file
    pool: Optional[str] = None  # the edge sends the calls to this pool's gateways

    @classmethod
    def __pre_deserialize__(cls, data):
        # Skip dbt-duckdb's check that `database` matches a local `path`: there is no local database.
        data = {**data, "path": ":memory:"}
        data.setdefault("database", "lake")
        return super(DuckDBCredentials, cls).__pre_deserialize__(data)

    def __post_init__(self):
        super().__post_init__()
        self._ducklake_dbs.add(self.database)  # the lake is DuckLake: no CASCADE on drops

    @property
    def type(self):
        return "limnos"

    @property
    def unique_field(self):
        return self.uri

    def _connection_keys(self):
        return ("uri", "pool", "database", "schema", "tls_root_certs")  # never the token


# Marks a statement sent inside an open transaction, for the gateway (see Cursor.execute).
IN_TRANSACTION = "/* limnos: in transaction */\n"
# dbt's query comment, as the default query-comment writes it for a node.
NODE_COMMENT = re.compile(r'/\*\s*\{[^*]*"node_id":\s*"[^"]+"[^*]*\}\s*\*/')


class Cursor:
    """An ADBC cursor that takes dbt-duckdb's SQL. The gateway runs one statement per call, so scripts are
    split into statements. Each carries the node's query comment, which the gateway pins the model by."""

    def __init__(self, cursor, handle):
        self._cursor, self._handle = cursor, handle
        self.description, self._rows = None, []

    def execute(self, sql, bindings=None):
        if bindings:
            statements = [(sql, None)]  # dbt binds parameters only to single statements (seed inserts)
        else:
            statements = [(s.query, s.type) for s in duckdb.extract_statements(sql)]
        comment = NODE_COMMENT.search(sql)
        self.description, self._rows = None, []
        for statement, kind in statements:
            # Without a comment of its own (dbt's seed inserts have none), a statement inside a transaction
            # takes its BEGIN's, so the gateway runs it in that model's pinned session.
            prefix = comment[0] + "\n" if comment else self._handle.open or ""
            if prefix and prefix.strip() not in statement:
                statement = prefix + statement
            transaction = kind == duckdb.StatementType.TRANSACTION
            if transaction:  # COMMIT and ROLLBACK end the model's pin on the gateway, even when they fail
                self._handle.open = None
            elif self._handle.open is not None:
                # A gateway without this transaction refuses the statement instead of running it on its own.
                statement = IN_TRANSACTION + statement
            self._cursor.execute(statement, bindings or None)
            # The gateway runs a statement when its result is fetched, and ADBC fetches in the background:
            # read it all now, so a statement has finished before the next one starts, whether or not dbt
            # reads its result. Results dbt reads are small (metadata, test counts).
            table = self._cursor.fetch_arrow_table()
            self.description = self._cursor.description
            self._rows = list(zip(*(column.to_pylist() for column in table.columns)))
            if transaction and re.match(r"\s*(BEGIN|START)\b", statement.rsplit("*/", 1)[-1], re.I):
                self._handle.open = prefix
        return self

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size=None):
        rows, self._rows = self._rows[:size or 1], self._rows[size or 1:]
        return rows

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class Handle:
    def __init__(self, conn):
        self._conn = conn
        self.open = None  # while a transaction is open, its BEGIN's query comment ("" if it had none)

    def cursor(self):
        return Cursor(self._conn.cursor(), self)

    def rollback(self):
        """dbt rolls back after an error, without a query comment: send ROLLBACK with the model's own, so it
        reaches that model's pin. A pin the gateway has already dropped (its server died) is fine to miss."""
        if self.open is not None:
            try:
                Cursor(self._conn.cursor(), self).execute(self.open + "ROLLBACK")
            except Exception:
                pass
            self.open = None

    def close(self):
        self.rollback()
        self._conn.close()


class GatewayEnvironment(Environment):
    """Where dbt-duckdb's SQL runs: one Flight SQL connection to the gateway per dbt connection."""

    def handle(self):
        c = self.creds
        # The gateway keys pins on this connection: one id per dbt connection.
        options = {"adbc.flight.sql.authorization_header": f"Bearer {c.token}",
                   "adbc.flight.sql.rpc.call_header.x-limnos-session": uuid.uuid4().hex}
        if c.pool:
            options["adbc.flight.sql.rpc.call_header.x-limnos-pool"] = c.pool
        if c.tls_root_certs:
            options["adbc.flight.sql.client_option.tls_root_certs"] = Path(c.tls_root_certs).read_text()
        return Handle(flightsql.connect(c.uri, db_kwargs=options, autocommit=True))

    def submit_python_job(self, handle, parsed_model, compiled_code):
        raise DbtRuntimeError("Python models can't run through the Limnos gateway")

    def load_source(self, plugin_name, source_config):
        raise DbtRuntimeError("dbt-duckdb plugins can't run through the Limnos gateway")

    def store_relation(self, plugin_name, target_config):
        raise DbtRuntimeError("dbt-duckdb plugins and external materializations can't run through the Limnos gateway")

    @classmethod
    def is_cancelable(cls):
        return False

    @classmethod
    def cancel(cls, connection):
        pass


class LimnosConnectionManager(DuckDBConnectionManager):
    TYPE = "limnos"

    # dbt sends BEGIN and COMMIT without its query comment; the gateway needs the node_id in them to pin the model.
    def add_begin_query(self):
        return self.add_query(self._add_query_comment("BEGIN"), auto_begin=False)

    def add_commit_query(self):
        return self.add_query(self._add_query_comment("COMMIT"), auto_begin=False)

    @classmethod
    def open(cls, connection):
        if connection.state == ConnectionState.OPEN:
            return connection
        with cls._LOCK:
            # dbt-duckdb's adapter reads the environment from DuckDBConnectionManager itself.
            if DuckDBConnectionManager._ENV is None or DuckDBConnectionManager._ENV.creds != connection.credentials:
                DuckDBConnectionManager._ENV = GatewayEnvironment(connection.credentials)
            try:
                connection.handle = DuckDBConnectionManager._ENV.handle()
            except Exception as e:
                connection.handle, connection.state = None, ConnectionState.FAIL
                raise FailedToConnectError(str(e))
            connection.state = ConnectionState.OPEN
        return connection


class LimnosAdapter(DuckDBAdapter):
    ConnectionManager = LimnosConnectionManager

    def pre_model_hook(self, config):
        """Refuse, before a model runs, what can't be spread over the gateway's Quack servers."""
        comment = self.config.query_comment.comment
        if not comment or "node_id" not in comment:
            raise DbtRuntimeError("dbt-limnos needs dbt's query comment with the node_id (the default "
                                  "query-comment): the gateway keeps each model on one Quack server by it")
        model = getattr(config, "model", None)
        if getattr(model, "language", "sql") == "python":
            raise DbtRuntimeError("Python models can't run through the Limnos gateway")
        self._in_lake(config.get("database"), getattr(model, "name", "this model"))
        return super().pre_model_hook(config)

    def create_schema(self, relation):
        """dbt creates the schemas a run needs before any model runs: refuse one outside the lake here already."""
        self._in_lake(relation.database, f"the schema {relation.database}.{relation.schema}")
        return super().create_schema(relation)

    def _in_lake(self, database, what):
        lake = self.config.credentials.database
        if database and database != lake:
            raise DbtRuntimeError(f"{what} is in the database {database}: models must be in the lake ({lake}), "
                                  "the only one every Quack server sees")


Plugin = AdapterPlugin(
    adapter=LimnosAdapter,
    credentials=LimnosCredentials,
    include_path=limnos.PACKAGE_PATH,
    dependencies=["duckdb"],
)
