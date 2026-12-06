import sqlite3

from typing import Any, Iterator, cast, overload

from sqlengine.exceptions import TableIndexError, OutsideTransactionError

from .connection import ConnectionManager
from .types import SqlValue
from .repr  import to_html


class Fetch[T, *Ts]:
    """
    Fetcher of a built query. Rows are typed as `tuple[T, *Ts]`, where `T`
    is the type of the first column and `Ts` are the types of the rest.

    Example:

    ```python
    rows = Fetch[int, str](query, *args, connection_manager=cm).all()  # list[tuple[int, str]]
    ```
    """

    def __init__(
            self,
            query : str,
            *args : SqlValue,
            connection_manager : ConnectionManager,
        ) -> None:

        self._query = query
        self._args = args
        self._connection = connection_manager


    def __call__(self) -> list[tuple[T, *Ts]]:
        """ Shortcut to `all()` method """
        return self.all()


    def first(self) -> tuple[T, *Ts] | None:
        """ Fetch first row or `None` if it does not exist """
        out = self._connection._fetch(self._query, self._args, method="fetchone")
        return cast(tuple[T, *Ts] | None, out)


    def one(self) -> tuple[T, *Ts]:
        """ Same as `first` but if query returns `None` - will raise `TableIndexError` """
        if (out := self.first()) is not None:
            return out

        raise TableIndexError("No rows exist for the provided query")


    def many(self, size : int = 1) -> list[tuple[T, *Ts]]:
        """ Fetch first `size` rows """
        out = self._connection._fetch(self._query, self._args, method="fetchmany", size=size)
        return cast(list[tuple[T, *Ts]], out)


    def all(self) -> list[tuple[T, *Ts]]:
        """ Fetch all rows """
        out = self._connection._fetch(self._query, self._args, method="fetchall")
        return cast(list[tuple[T, *Ts]], out)


    def sole(self) -> tuple[T, *Ts]:
        """
        Fetch exactly one row if only one row for this query exists.
        Otherwise, raise `TableIndexError`
        """
        out = self.many(size=2)

        if len(out) != 1:
            raise TableIndexError(
                "Expected exactly one row to be fetched, "
                f"but got {'0' if len(out) < 1 else 'more than 1'}"
            )

        return out[0]


    @overload
    def scalar(self) -> T | None: ...
    @overload
    def scalar[D](self, default : D) -> T | D: ...

    def scalar[D](self, default : D | None = None) -> T | D | None:
        """
        Value of the first column of the first row, or `default`.

        `default` replaces `None` in both cases where it can occur: when the
        query matches no rows, and when the fetched value itself is `NULL`.
        Other falsy values (`0`, `""`, `False`) are returned as is.

        Args:
            default (D): Value returned instead of `None`. Defaults to `None`

        Returns:
            scalar (T | D): First column of the first row, `default` or `None`
        """
        row = self.first()
        value = row[0] if row is not None else None

        return default if value is None else value

    def iter(self) -> Iterator[tuple[T, *Ts]]:
        """
        Iterate over rows one by one. Requires an open transaction.

        Example:

        ```python
        with table.transaction():
            for row in table.select.where.gt("Age", 30).then.fetch.iter():
                process_row(row)
        ```
        """
        cursor = self._open_cursor("iter")

        def rows() -> Iterator[tuple[T, *Ts]]:
            while (row := cursor.fetchone()) is not None:
                yield row

        return rows()


    def itermany(self, size : int) -> Iterator[list[tuple[T, *Ts]]]:
        """
        Iterate over rows in batches of `size`. Requires an open transaction.

        Args:
            size (int): Number of rows in each batch (the last one may be smaller)

        Example:

        ```python
        with table.transaction():
            for batch in table.select.fetch.itermany(1000):
                process_batch(batch)
        ```
        """
        if size < 1:
            raise ValueError(f"Batch size must be at least 1, got {size}")

        cursor = self._open_cursor("itermany")

        def batches() -> Iterator[list[tuple[T, *Ts]]]:
            while batch := cursor.fetchmany(size):
                yield batch

        return batches()


    def __iter__(self) -> Iterator[tuple[T, *Ts]]:
        """ Same as `iter()`: `for row in fetch` """
        return self.iter()


    def _open_cursor(self, method : str) -> sqlite3.Cursor:
        """
        Checks the transaction and executes the query on a new cursor. Done eagerly,
        so errors are raised where `iter`/`itermany` is called, not on the first `next()`
        """
        if not self._connection.in_transaction():
            raise OutsideTransactionError(
                f"To use `{method}()` you have to keep open the transaction of the table"
            )

        cursor = self._connection.tx_conn.cursor()
        cursor.execute(self._query, self._args)
        return cursor


    def __repr__(self) -> str:
        return f"{self._query} {self._args}"


    def _repr_html_(self) -> str | None:
        """
        Jupyter representation: first 25 rows of the query as a table. 
        Column headers are named as SQLite reports them for this query
        """
        limit = 26
        columns, repr_rows = self._connection._fetch_described(self._query, self._args, size=limit)

        if not columns:
            return None

        return to_html(columns, repr_rows, limit=limit-1)


type AnyFetch = Fetch[Any, *tuple[Any, ...]]
""" Fetch with unknown column types, e.g. when columns are selected by name strings """
