import csv
from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any, Self, overload

from sqlengine._core.schema import Schema
from sqlengine._db.connection import BasicManager
from sqlengine._db.fetch import Fetch
from sqlengine._sql import gen as sql
from sqlengine._sql.query import SelectQuery
from sqlengine._types import SqlValue
from sqlengine.exceptions import SqlEngineError

from .clause import ClauseProtocol


class BasicStatement[W : ClauseProtocol](ABC):
    """
    Statement object that helps you build queries and execute them.

    Holds the state in its final form (column names and clauses), subclasses
    only translate arguments of their API into it. `W` is a type of the clause.
    """

    def __init__(self, connection : BasicManager, tableschema : Schema) -> None:
        self._tableschema = tableschema
        self._connection  = connection
        self.reset()


    def reset(self) -> None:
        """ Reset statement to reuse the object """
        self._where : W | None = None


    @abstractmethod
    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        """ Build complete expression with sorted arguments and operations """


    def _build_where(self) -> tuple[str, tuple[SqlValue, ...]]:
        return self._where.build() if self._where is not None else ("", ())


    def __repr__(self) -> str:
        query, args = self.build()
        return f"{self.__class__.__name__}(query='{query}' args={args})"



class BasicSelect[W : ClauseProtocol, T, *Ts](BasicStatement[W], ABC):

    def reset(self) -> None:
        super().reset()
        self._columns  : list[str]                     = []
        self._group_by : list[str]                     = []
        self._order    : list[tuple[str, bool]]        = []
        self._limit    : tuple[int, int | None] | None = None
        self._having   : W | None                      = None


    def _build_having(self):
        return self._having.build() if self._having is not None else ("", ())


    def limit(self, limit : int, offset : int | None = None) -> Self:
        """ Limit number of returned rows """
        self._limit = (limit, offset)
        return self


    def build(self) -> tuple[str, tuple[SqlValue, ...]]:

        builder = SelectQuery(
            self._tableschema["tablename"]
        )\
            .set_cols(self._columns)\
            .set_where(self._build_where())\
            .set_group(self._group_by)\
            .set_having(self._build_having())\
            .set_order(self._order)\
            .set_limit(self._limit)

        return builder.get_query()


    @property
    def fetch(self) -> Fetch[T, *Ts]:
        query, args = self.build()
        return Fetch[T, *Ts](query, *args, connection_manager=self._connection)


    def to_csv(self, filename : str | Path, stream_batch_size : int | None = None) -> None:
        """
        Write selected rows to a csv file. Header is named as SQLite reports the columns

        Args:
            filename (str | Path): Path to write to
            stream_batch_size (int | None): If not None, will stream all rows to csv in batches
                of provided size; must be at least 1
        """
        if stream_batch_size is not None and stream_batch_size < 1:
            raise ValueError(f"`stream_batch_size` must be at least 1, got {stream_batch_size}")

        columns, batches = self.fetch._described(stream_batch_size)

        with open(filename, 'w', newline='') as file:
            writer = csv.writer(file)
            writer.writerow(columns)

            for rows in batches:
                writer.writerows(rows)


    @overload
    def to_dicts(self, stream_batch_size : None = None) -> list[dict[str, SqlValue]]: ...
    @overload
    def to_dicts(self, stream_batch_size : int) -> Iterator[list[dict[str, SqlValue]]]: ...
    def to_dicts(
            self, stream_batch_size : int | None = None
        ) -> list[dict[str, SqlValue]] | Iterator[list[dict[str, SqlValue]]]:
        """
        Convert selected rows to pandas friendly format. Keys are named as SQLite reports the columns

        Args:
            stream_batch_size (int | None): If not None, rows are not loaded all at once,
                but returned as an iterator over batches of provided size; must be at least 1

        Returns:
            out (list[dict[str, SqlValue]] | Iterator[list[dict[str, SqlValue]]]):
                list of rows mappings or iterator over such lists

        Example:

            ```python
            import pandas as pd

            df = pd.DataFrame(table.select.to_dicts())

            for batch in table.select.to_dicts(stream_batch_size=100):
                process_batch(batch)
            ```
        """
        if stream_batch_size is not None and stream_batch_size < 1:
            raise ValueError(f"`stream_batch_size` must be at least 1, got {stream_batch_size}")

        columns, batches = self.fetch._described(stream_batch_size)

        def convert(rows : Sequence[tuple[Any, ...]]) -> list[dict[str, SqlValue]]:
            return [dict(zip(columns, row)) for row in rows]

        if stream_batch_size is None:
            return convert(next(batches))

        return map(convert, batches)


    def _repr_html_(self):
        return self.fetch._repr_html_()


    def __repr__(self) -> str:
        return repr(self.fetch)


    def __iter__(self) -> Iterator[tuple[T, *Ts]]:
        """ Select statement rows iterator, same as `fetch.iter()` """
        return iter(self.fetch)



class BasicMutation[W : ClauseProtocol](BasicStatement[W], ABC):

    def execute(self) -> None:
        """ Execute built statement """
        query, args = self.build()
        self._connection.execute(query, *args)



class BasicUpdate[W : ClauseProtocol](BasicMutation[W], ABC):

    def reset(self) -> None:
        super().reset()
        self._set_cols : list[str]      = []
        self._set_args : list[SqlValue] = []


    def build(self) -> tuple[str, tuple[SqlValue, ...]]:

        if not self._set_cols:
            raise SqlEngineError("Update statement must set at least one column")

        where_clause, args = self._build_where()
        query = sql.update_rows(self._tableschema["tablename"], self._set_cols, where_clause)
        return query, (*self._set_args, *args)



class BasicDelete[W : ClauseProtocol](BasicMutation[W], ABC):

    def build(self) -> tuple[str, tuple[SqlValue, ...]]:

        where_clause, args = self._build_where()

        if not where_clause:
            raise SqlEngineError("Delete statement must have a where clause")

        return sql.delete_rows(self._tableschema["tablename"], where_clause), args
