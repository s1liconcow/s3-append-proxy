"""Python access to the Rust client's append-backed stores."""

from collections.abc import MutableMapping
from contextlib import contextmanager

from ._native import AppendClient, CommitUnknownError, ConflictError, PendingCommitError, StoreError

__all__ = ["AppendClient", "BTree", "CommitUnknownError", "ConflictError", "PendingCommitError", "StoreError"]


class BTree:
    """A named B+ tree of byte keys and values."""

    def __init__(self, client, name):
        self._store = client._btree(name)

    @contextmanager
    def transaction(self):
        """Use a dict-like snapshot and commit its changes on normal exit."""
        self._store.begin()
        mapping = _TransactionMapping(self._store)
        try:
            yield mapping
        except BaseException:
            self._store.rollback()
            raise
        else:
            self._store.commit()
        finally:
            mapping._store = None

    def retry_commit(self):
        """Resolve a pending commit with its original append intent."""
        return self._store.retry_commit()


class _TransactionMapping(MutableMapping):
    def __init__(self, store):
        self._store = store

    def _active(self):
        if self._store is None:
            raise StoreError("transaction is closed")
        return self._store

    def __getitem__(self, key):
        value = self._active().get(key)
        if value is None:
            raise KeyError(key)
        return value

    def __setitem__(self, key, value):
        self._active().insert(key, value)

    def __delitem__(self, key):
        if not self._active().remove(key):
            raise KeyError(key)

    def __iter__(self):
        return (key for key, _ in self.scan(limit=2**32 - 1))

    def __len__(self):
        return len(self.scan(limit=2**32 - 1))

    def scan(self, start=None, end=None, *, limit=100):
        """Return entries in byte order from inclusive start to exclusive end."""
        return self._active().scan(start, end, limit)
