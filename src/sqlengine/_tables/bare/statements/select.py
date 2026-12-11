from typing import Literal, Self

from sqlengine.exceptions import SqlEngineError

from sqlengine._common import sqlgen as sql
from sqlengine._common.connection import ConnectionManager, TransactionManager, BasicConnectionManager
from sqlengine._common.fetch import Fetch
from sqlengine._common.types import SqlValue, Schema
from sqlengine._common import SelectQuery

from sqlengine._tables.base import BasicSelect
from .statement import StatementBare


class SelectBare[T, *Ts](StatementBare, BasicSelect):

    def __init__(self, connection : BasicConnectionManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        
        self._columns   : list[str] = []
        # self._order_by  : list[str] = []
        self._order     : list[tuple[str, bool]] = []
        self._group_by  : list[str] = []
        self._aggregate : str | None = None
        self._limit : tuple[int, int | None] | None = None


    def __call__(self, *columns : str) -> Self:
        """ Shortcut to columns selector """
        return self.columns(*columns)
    

    def columns(self, *columns : str) -> Self:
        """ Columns selector """
        self._columns.extend(columns)
        return self
    
    
    def aggregate(self, by : Literal['COUNT', 'SUM', 'AVG', 'MIN', 'MAX']) -> Self:
        """ Aggregate by provided method """
        if self._aggregate:
            raise SqlEngineError("Can't aggregate columns multiple times")
        
        self._aggregate = by
        return self

    
    def order_by(self, column : str, ascending : bool = True) -> Self:
        """ Order returned rows by provided column """
        self._order.append((column, ascending))
        return self
    

    def group_by(self, *columns : str) -> Self:
        """ Group by provided columns """
        self._group_by.extend(columns)
        return self
    

    def limit(self, limit : int, offset : int | None = None) -> Self:
        """ Limit number of returned rows """
        self._limit = (limit, offset)
        return self


    @property
    def fetch(self) -> Fetch[T, *Ts]:
        """
        Builds the query and wraps it into a `Fetch` that executes it:
        `first`, `one`, `sole`, `many`, `all`, `scalar`, `iter` and `itermany`.

        The query is built at the moment of access, so later changes
        to this statement don't affect the returned `Fetch`.

        Example:

        ```python
        table.select("Name").where.eq("ID", 3).then.fetch.one()
        table.select.aggregate("COUNT").fetch.scalar(default=0)
        ```
        """
        query, args = self.build()
        return Fetch(query, *args, connection_manager=self._connection)


    def __build(self):
        builder = SelectQuery(self._tableschema["tablename"])
        builder\
            .set_cols(self._columns)\
            .set_where(self.where.build())\
            .set_group_by(self._group_by)\
            .set_order(self._order)\
            .set_limit(self._limit)

        return builder.get_query()


    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:
        builder = SelectQuery(self._tableschema["tablename"])
        builder\
            .set_cols(self._columns)\
            .set_aggr(self._aggregate)\
            .set_where((where_clause, args) if where_clause else None)\
            .set_group_by(self._group_by)\
            .set_order(self._order)\
            .set_limit(self._limit)

        return builder.get_query()
    
    
    def _reset(self) -> None:
        self._columns   = []
        self._order_by  = []
        self._group_by  = []
        self._aggregate = None
        self._limit     = None


    def _resolve_columns(self) -> list[str]:
        return (
            list(self._tableschema["columns"])
            if len(self._columns) == 0 or "*" in self._columns 
            else self._columns
        )


    def __repr__(self) -> str:
        return repr(self.fetch)