"""SQLite DB-API subset used by the SQLAlchemy adapter."""

from itertools import islice

from ._native import IntegrityError, StoreError, sqlite_version

apilevel = "2.0"
threadsafety = 1
paramstyle = "qmark"
sqlite_version_info = tuple(map(int, sqlite_version.split(".")))
Error = StoreError
Binary = bytes


class ProgrammingError(Error):
    pass


def connect(*, client, name):
    return Connection(client._database(name))


class Connection:
    def __init__(self, store):
        self._store = store

    def _open_store(self):
        if self._store is None:
            raise ProgrammingError("connection is closed")
        return self._store

    def _run(self, sql, parameters):
        return self._open_store().run(sql, parameters)

    def cursor(self):
        self._open_store()
        return Cursor(self)

    def commit(self):
        self._open_store().commit()

    def rollback(self):
        self._open_store().rollback()

    def retry_commit(self):
        return self._open_store().retry_commit()

    def close(self):
        if self._store is not None:
            self.rollback()
            self._store = None


class Cursor:
    arraysize = 1

    def __init__(self, connection):
        self.connection = connection
        self._clear()
        self.lastrowid = None

    def _clear(self):
        self.description = None
        self.rowcount = -1
        self._rows = None

    def _open_connection(self):
        if self.connection is None:
            raise ProgrammingError("cursor is closed")
        return self.connection

    def execute(self, sql, parameters=()):
        self._clear()
        result, changed, self.lastrowid = self._open_connection()._run(sql, parameters)
        if result is not None:
            columns, rows = result
            self.description = tuple((name, None, None, None, None, None, None) for name in columns)
            self._rows = iter(rows)
        else:
            self.rowcount = changed
        return self

    def executemany(self, sql, parameter_sets):
        self._open_connection()._open_store()
        self._clear()
        lastrowid = self.lastrowid
        total = 0
        for parameters in parameter_sets:
            self.execute(sql, parameters)
            total = total + self.rowcount if total >= 0 and self.rowcount >= 0 else -1
        self._clear()
        self.rowcount = total
        self.lastrowid = lastrowid
        return self

    def _result_rows(self):
        self._open_connection()._open_store()
        if self._rows is None:
            raise ProgrammingError("no result rows")
        return self._rows

    def fetchone(self):
        return next(self._result_rows(), None)

    def fetchmany(self, size=None):
        return list(islice(self._result_rows(), self.arraysize if size is None else size))

    def fetchall(self):
        return list(self._result_rows())

    def close(self):
        self._clear()
        self.connection = None
