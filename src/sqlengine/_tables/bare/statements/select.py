from typing import Literal, Iterator, Self

from sqlengine.exceptions import SqlEngineError

from sqlengine._common import sqlgen as sql
from sqlengine._common.connection import ConnectionManager
from sqlengine._common.fetch import Fetch
from sqlengine._common.types import SqlValue, Schema, FetchRow

from sqlengine._tables.base import BasicSelect
from .statement import StatementBare


class SelectBare[T, *Ts](StatementBare, BasicSelect):

    def __init__(self, connection : ConnectionManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        
        self._columns   : list[str] = []
        self._order_by  : list[str] = []
        self._group_by  : list[str] = []
        self._aggregate : str | None = None
        self._limit     : int | None = None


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
        order = "ASC" if ascending else "DESC"
        self._order_by.append(f"{column} {order}")
        return self
    

    def group_by(self, *columns : str) -> Self:
        """ Group by provided columns """
        self._group_by.extend(columns)
        return self
    

    def limit(self, n : int) -> Self:
        """ Limit number of returned rows """
        self._limit = n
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


    def __iter__(self) -> Iterator[FetchRow]:
        """ 
        Select statement rows iterator, same as `fetch.iter()`.
        Requires an open transaction.

        Example:
        
        ```python
        with table.transaction():
            for row in table.select.where.gt("Age", 30):
                process_row(row)
        ```
        """

        return iter(self.fetch)
    

    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:

        order   = sql.format_list(self._order_by, brackets=False) if self._order_by else None
        group   = sql.format_list(self._group_by, brackets=False) if self._group_by else None
        columns = sql.format_list(self._columns,  brackets=False) if self._columns  else None
        
        columns = "*" if not columns else columns
        columns = columns if not self._aggregate else f"{self._aggregate}({columns})"

        if self._limit is not None:
            limit = "?"
            args  = (*args, self._limit)
        
        else:
            limit = None
        
        query = sql.select(
            tablename   = self._tableschema["tablename"], 
            columns     = columns, 
            where_clause= where_clause, 
            order_by    = order, 
            group_by    = group,
            limit       = limit,
        )
        
        return query, args
    
    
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


    def _repr_html_(self) -> str | None:
        return self.fetch._repr_html_()