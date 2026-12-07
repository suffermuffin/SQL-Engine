from typing import Self, Any, overload

from sqlengine._common.types import Schema, SqlValue
from sqlengine._common.connection import ConnectionManager
from sqlengine._common.fetch import Fetch
from sqlengine._common import sqlgen as sql

from .statement import StatementTyped
from ..column import Column
from ..clause import Clause
from ...base.statements import BasicSelect
from ...bare.statements import SelectBare


class SelectTyped[T, *Ts](StatementTyped, BasicSelect[T, *Ts]):

    
    def __init__(self, connection: ConnectionManager, tableschema: Schema, *columns : Column) -> None:
        super().__init__(connection, tableschema)
        self._columns = columns
        self._order : dict[Column, bool] = {}
        self._limit : int | None = None


    def __call__(self, *columns : Column) -> Self:
        self._columns = columns
        return self


    def order_by(self, column : Column, ascending : bool = True) -> Self:
        self._order[column] = ascending
        return self


    def limit(self, limit : int) -> Self:
        self._limit = limit
        return self


    def _build_query(self) -> tuple[str, tuple[SqlValue, ...]]:
        later_args = []
        clause, args = self._build_clause()
        tablename = self._tableschema["tablename"]

        limit = None
        order = None

        if self._limit is not None:
            limit = "?"
            later_args.append(self._limit)

        if len(self._order) > 0:
            order = ", ".join(
                [
                    f"{col.name} {'ASC' if is_asc else 'DESC'}"
                    for col, is_asc in self._order.items()
                ]
            )
        query = sql.select(
            tablename, self.sel_colnames, clause,
            order_by=order,
            limit=limit
        )

        return query, (*args, *later_args)
        

    @property
    def fetch(self):
        query, args = self._build_query()
        return Fetch[T, *Ts](query, *args, connection_manager=self._connection)


class SelectBuilder[T, *Ts](SelectTyped):


    @property
    def _typed_select(self) -> SelectTyped[T, *Ts]:
        return SelectTyped[T, *Ts](self._connection, self._tableschema)
    

    def where(self, clause: Clause) -> SelectTyped[T, *Ts]:
        return self._typed_select.where(clause)


    @overload
    def __call__[A : SqlValue](self, c1: Column[A], /) -> SelectTyped[A]: ...
    
    @overload
    def __call__[A : SqlValue, B : SqlValue](
        self, c1: Column[A], c2: Column[B], /
    ) -> SelectTyped[A, B]: ...
    
    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, c1: Column[A], c2: Column[B], c3: Column[C], /
    ) -> SelectTyped[A, B, C]: ...
    
    @overload
    def __call__(self, *cols: Column[Any]) -> SelectTyped[T, *Ts]: ...
    
    @overload
    def __call__(self, *cols: str) -> SelectBare[Any, tuple[Any, ...]]: ...

    def __call__(self, *cols):

        if len(cols) < 1:
            return SelectTyped[T, *Ts](self._connection, self._tableschema)
        
        if all(isinstance(c, Column) for c in cols):
            return SelectTyped(self._connection, self._tableschema, *cols)
        
        if all(isinstance(c, str) for c in cols):
            return SelectBare(self._connection, self._tableschema)(*cols)
        
        raise TypeError(f"Unexpected column types sequence: {[type(c) for c in cols]}")