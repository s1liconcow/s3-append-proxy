"""SQLAlchemy dialect for SQLite transactions through the Rust client."""

from sqlalchemy.dialects.sqlite.base import SQLiteDialect
from sqlalchemy.engine import reflection

from . import dbapi


class AppendDialect(SQLiteDialect):
    driver = "append"
    supports_statement_cache = True

    @classmethod
    def import_dbapi(cls):
        return dbapi

    def create_connect_args(self, url):
        return (), {}

    def _get_server_version_info(self, connection):
        return dbapi.sqlite_version_info

    def get_isolation_level(self, dbapi_connection):
        return "SERIALIZABLE"

    def get_isolation_level_values(self, dbapi_connection):
        return ["SERIALIZABLE"]

    def set_isolation_level(self, dbapi_connection, level):
        # The Rust client sets transaction isolation when it opens each snapshot.
        pass

    @reflection.cache
    def has_table(self, connection, table_name, schema=None, **kwargs):
        self._ensure_has_table_connection(connection)
        if schema not in (None, "main"):
            return False
        # The Rust connection's authorizer restricts PRAGMA table_info.
        result = connection.exec_driver_sql(
            "SELECT 1 FROM main.sqlite_schema WHERE name = ? COLLATE NOCASE "
            "AND type IN ('table', 'view')",
            (table_name,),
        )
        return result.scalar() is not None
