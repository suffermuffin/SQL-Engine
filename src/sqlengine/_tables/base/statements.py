from abc import ABC, abstractmethod
from collections.abc import Iterator
from typing import Self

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



class BasicSelect[W : ClauseProtocol, T, *Ts](BasicStatement[W], ABC):

    def reset(self) -> None:
        super().reset()
        self._columns  : list[str]                     = []
        self._group_by : list[str]                     = []
        self._order    : list[tuple[str, bool]]        = []
        self._limit    : tuple[int, int | None] | None = None
        self._having   : W | None                      = None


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
            .set_having(self._having.build() if self._having is not None else None)\
            .set_order(self._order)\
            .set_limit(self._limit)

        return builder.get_query()


    @property
    def fetch(self) -> Fetch[T, *Ts]:
        query, args = self.build()
        return Fetch[T, *Ts](query, *args, connection_manager=self._connection)


    def _resolve_columns(self) -> list[str]:
        """ Names of the returned columns """
        return (
            list(self._tableschema["columns"])
            if len(self._columns) == 0 or "*" in self._columns
            else self._columns
        )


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
