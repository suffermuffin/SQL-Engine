import sqlite3
import logging
import os
import weakref
import uuid

from pathlib import Path
from abc import ABC, abstractmethod
from typing import overload
from typing import (
    Literal, Sequence, 
    Callable, Any, Self
)

from sqlengine._types import SqlValue, SqlRow, FetchRow
from sqlengine.exceptions import (
    TransactionError, SqlEngineError
)


logger = logging.getLogger("sqlengine")
logger.setLevel(os.getenv("SQL_ENGINE_LOG_LEVEL", "WARNING").upper())


class _ExecutorIO(ABC):

    database : str | Path

    @property
    @abstractmethod
    def conn(self) -> sqlite3.Connection: ...


    def _read[R](self, query, args, read: Callable[[sqlite3.Cursor], R]) -> R:
        logger.debug(f"{self.database}: {query} {args}")
        return read(self.conn.execute(query, args))


    def _write(self, query, args, method) -> None:
        logger.debug(f"{self.database}: {query} {args}")
        getattr(self.conn, method)(query, args)


class SqliteIO(_ExecutorIO, ABC):

    @overload
    def _fetch(
        self, 
        query : str, 
        args : SqlRow, 
        method : Literal["fetchone"]
    ) -> FetchRow | None: ...
    @overload
    def _fetch(
        self, 
        query : str, 
        args : SqlRow, 
        method : Literal["fetchall", "fetchmany"], 
        size : int = 1
    ) -> list[FetchRow]: ...
    def _fetch(
            self, 
            query  : str, 
            args   : SqlRow = (), 
            method : Literal["fetchone", "fetchall", "fetchmany"] = "fetchall",
            size   : int = 1
        ) -> FetchRow | list[FetchRow] | None:

        def read(cursor : sqlite3.Cursor) -> FetchRow | list[FetchRow] | None:
            if method == "fetchmany":
                return cursor.fetchmany(size)
            return getattr(cursor, method)()

        return self._read(query, args, read)

    @overload    
    def _execute(
        self, 
        query : str, 
        args : tuple[SqlValue, ...], 
        method : Literal["execute"]
    ) -> None: ...
    @overload
    def _execute(
        self, 
        query : str, 
        args : Sequence[SqlRow], 
        method : Literal["executemany"]
    ) -> None: ...
    def _execute(
            self, 
            query  : str,
            args   : tuple[SqlValue, ...] | Sequence[SqlRow] = (),
            method : Literal["execute", "executemany"] = "execute"
        ) -> None:
        self._write(query, args, method)


class BasicManager(SqliteIO, ABC):
    """ Base class for connection managers """
    
    _conn: sqlite3.Connection
    
    def __init__(
            self, database : str | Path | Literal[":memory:"], **params
        ) -> None:

        if "autocommit" in params:
            raise SqlEngineError(
                "`autocommit` is managed by the module. Use `transaction` method."
            )
        
        self.database = database
        self.params = params


    @abstractmethod
    def in_transaction(self) -> bool:
        """ Returns `True` if connection is in transaction """


    def __enter__(self) -> Self:
        return self


    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()


    def _fetch_described(
            self, 
            query : str, 
            args  : SqlRow = (), 
            size  : int = 1
        ) -> tuple[list[str], list[FetchRow]]:
        """
        Fetches first `size` rows together with the column names of the result,
        taken from `cursor.description` (so aliases and expressions like `COUNT(*)` 
        are named as SQLite reports them). Empty names list if query returns no columns.

        Args:
            query (str): SQL query
            args (tuple[SqlValue, ...]): Arguments to the execution
            size (int): Number of rows to fetch

        Returns:
            out (tuple[list[str], list[FetchRow]]): column names and rows
        """
        def read(cursor : sqlite3.Cursor) -> tuple[list[str], list[FetchRow]]:
            columns = [col[0] for col in cursor.description or ()]
            return columns, cursor.fetchmany(size)

        return self._read(query, args, read)


    def execute(self, query : str, *args) -> None:
        """
        Execute query on the current connection

        Args:
            query (str): SQL query to execute on SQLite3 DB
            *args (tuple[SqlValue, ...]): Arguments to the execution
        """
        return self._execute(query, args, method="execute")
    
    
    def executemany(self, query : str, args : Sequence[Any]) -> None:
        """
        Execute query on the current connection for multiple rows

        Args:
            query (str): SQL query to execute on SQLite3 DB
            args (list[tuple[SqlValue, ...]]): Arguments to the execution
        """
        return self._execute(query, args, method="executemany")


    def fetchall(self, query : str, *args : SqlValue) -> list[FetchRow]:
        """
        Fetch all rows based on `query`

        Args:
            query (str): SQL query
            args (tuple[SqlValue, ...]): Arguments to the execution

        Returns:
            rows (list[FetchRow]): list of rows
        """
        return self._fetch(query, args, "fetchall")


    def fetchmany(self, query : str, *args : SqlValue, size : int = 1) -> list[FetchRow]:
        """
        Fetch first `size` rows based on `query`

        Args:
            query (str): SQL query
            args (tuple[SqlValue, ...]): Arguments to the execution
            size (int): Number of rows to return

        Returns:
            rows (list[FetchRow]): list of first `size` rows
        """
        return self._fetch(query, args, "fetchmany", size)


    def fetchone(self, query : str, *args : SqlValue) -> FetchRow | None:
        """
        Fetch first row based on `query`

        Args:
            query (str): SQL query
            args (tuple[SqlValue, ...]): Arguments to the execution

        Returns:
            row (FetchRow | None): Single row
        """
        return self._fetch(query, args, "fetchone")


    def close(self) -> None:
        """ Closes current connection """
        self._conn.close()
    
    
    @property
    def conn(self) -> sqlite3.Connection:
        return self._conn

    @property
    def cursor(self) -> sqlite3.Cursor:
        return self._conn.cursor()


class ConnectionManager(BasicManager):
    """ 
    Outside transaction connection manager for sqlite3. 
    Every query is commited on execute.
    
    Args:
        database (str | Path): 
            database filename to connect to. 
            If `":memory:"` is passed, then database will be set in memory.
        **params (**kwargs):
            Params to create connection with. 
            Reference: https://docs.python.org/3/library/sqlite3.html#sqlite3.connect
    """

    def __init__(
            self, database : str | Path | Literal[":memory:"], **params
        ) -> None:

        if database == ":memory:":
            database = f"file:/sqlengine-{uuid.uuid4().hex}?vfs=memdb"
            params = params.copy()
            params["uri"] = True
        
        super().__init__(database, **params)
        self.open()


    def open(self):
        """ Creates new conn property in place """
        self._conn = sqlite3.connect(self.database, **self.params)
        weakref.finalize(self, self._conn.close)


    def _write(self, query, args, method) -> None:
        with self._conn:
            super()._write(query, args, method)


    def transaction(self, autocommit: bool = True) -> "TransactionManager":
        return TransactionManager(self.database, autocommit, **self.params)


    def in_transaction(self) -> bool:
        return False


class TransactionManager(BasicManager):
    """ 
    Transaction connection manager for sqlite3. 
    Its own connection holding one transaction. 
    Commits only on clean exit (in case of `autocommit = True`) 
    and manual `commit` method calls. 
    """

    def __init__(self, database: str | Path, autocommit: bool = True, **params) -> None:
        super().__init__(database, **params)
        self.autocommit = autocommit
        self._conn = sqlite3.connect(self.database, **self.params)
        self._conn.execute("BEGIN IMMEDIATE")


    def commit(self) -> None:
        """ Commit current transaction """
        self._conn.commit()


    def rollback(self) -> None:
        """ Rollback current transaction """
        self._conn.rollback()

    
    def in_transaction(self) -> bool:
        return True


    def close(self) -> None:
        raise TransactionError(
            "A transaction's connection can't be closed manually; "
            "it closes when the `with` block ends. Use rollback() to discard changes."
        )


    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        try:
            if exc_val is not None:
                exc_val.add_note(f"Transaction on {self.database} was rolled back")
            elif self.autocommit:
                self.commit()
        finally:
            super().close()
