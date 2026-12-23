import logging
import sqlite3
from collections.abc import Iterator
from typing import cast, overload

from sqlengine._config import HTML_LIMIT
from sqlengine._core.repr import to_html
from sqlengine._db.connection import BasicManager
from sqlengine._types import SqlValue
from sqlengine.exceptions import TableIndexError

logger = logging.getLogger("sqlengine")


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
            connection_manager : BasicManager,
        ) -> None:

        self._query = query
        self._args = args
        self._connection = connection_manager


    def __call__(self) -> list[tuple[T, *Ts]]:
        """ Shortcut to `all()` method """
        return self.all()


    def first(self) -> tuple[T, *Ts] | None:
        """ Fetch first row or `None` if it does not exist """
        out = self._connection.fetchone(self._query, *self._args)
        return cast(tuple[T, *Ts] | None, out)


    def one(self) -> tuple[T, *Ts]:
        """ Same as `first` but if query returns `None` - will raise `TableIndexError` """
        if (out := self.first()) is not None:
            return out

        raise TableIndexError("No rows exist for the provided query")


    def many(self, size : int = 1) -> list[tuple[T, *Ts]]:
        """ Fetch first `size` rows """
        out = self._connection.fetchmany(self._query, *self._args, size=size)
        return cast(list[tuple[T, *Ts]], out)


    def all(self) -> list[tuple[T, *Ts]]:
        """ Fetch all rows """
        out = self._connection.fetchall(self._query, *self._args)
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
                f"but got {'0' if len(out) < 1 else f'{len(out)}'}"
            )

        return out[0]


    @overload
    def scalar(self) -> T | None: ...
    @overload
    def scalar[S, D](self : "Fetch[S | None, *Ts]", default : D) -> S | D: ...
    @overload
    def scalar[D](self, default : D) -> T | D: ...

    def scalar[D](self, default : D | None = None) -> T | D | None: # type: ignore[misc]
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
        Iterate over rows one by one, without loading all of them into memory.

        Example:

        ```python
        for row in table.select.fetch.iter():
            process_row(row)
        ```
        """
        cursor = self._open_cursor()

        def rows() -> Iterator[tuple[T, *Ts]]:
            while (row := cursor.fetchone()) is not None:
                yield row

        return rows()


    def itermany(self, size : int) -> Iterator[list[tuple[T, *Ts]]]:
        """
        Iterate over rows in batches of `size`, without loading all of them into memory.

        Args:
            size (int): Number of rows in each batch (the last one may be smaller)

        Example:

        ```python
        for batch in table.select.fetch.itermany(1000):
            process_batch(batch)
        ```
        """
        return self._described(size)[1]


    def _described(self, size : int | None = None) -> tuple[list[str], Iterator[list[tuple[T, *Ts]]]]:
        """
        Column names as SQLite reports them for this query, and its rows in batches
        of `size`, or all rows in a single batch if `size` is `None`. The query runs once,
        so names always match the rows.

        Args:
            size (int | None): Number of rows in each batch, `None` to fetch all at once

        Returns:
            out (tuple[list[str], Iterator[list[tuple[T, *Ts]]]]): column names and batches of rows
        """
        if size is not None and size < 1:
            raise ValueError(f"Batch size must be at least 1, got {size}")

        cursor  = self._open_cursor()
        columns = [col[0] for col in cursor.description or ()]

        def batches() -> Iterator[list[tuple[T, *Ts]]]:
            if size is None:
                yield cursor.fetchall()
                return
            while batch := cursor.fetchmany(size):
                yield batch

        return columns, batches()


    def __iter__(self) -> Iterator[tuple[T, *Ts]]:
        """ Same as `iter()`: `for row in fetch` """
        return self.iter()


    def _open_cursor(self) -> sqlite3.Cursor:
        logger.debug(f"{self._connection.database}: {self._query} {self._args}")
        cursor = self._connection.cursor
        cursor.execute(self._query, self._args)
        return cursor


    def __repr__(self) -> str:
        return f"{self._query} {self._args}"


    def _repr_html_(self) -> str | None:
        """
        Jupyter representation: first `HTML_LIMIT` rows of the query as a table. 
        Column headers are named as SQLite reports them for this query
        """
        columns, repr_rows = self._connection._fetch_described(self._query, self._args, size=HTML_LIMIT + 1)

        if not columns:
            return None

        return to_html(columns, repr_rows, limit=HTML_LIMIT)

