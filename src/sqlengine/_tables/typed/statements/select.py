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


class SelectTyped[T, *Ts](StatementTyped, BasicSelect):

    
    def __init__(self, connection: ConnectionManager, tableschema: Schema, *columns : Column) -> None:
        super().__init__(connection, tableschema)
        self._columns = columns


    def __call__(self, *columns : Column) -> Self:
        self._columns = columns
        return self


    @property
    def fetch(self):
        
        tablename = self._tableschema["tablename"]
        clause, args = self._build_clause()
        query = sql.select(tablename, self.sel_colnames, clause)

        return Fetch[T, *Ts](query, *args, connection_manager=self._connection)



class SelectBuilder[T, *Ts](SelectTyped):


    def where(self, clause: Clause) -> SelectTyped[T, *Ts]:
        return SelectTyped[T, *Ts](self._connection, self._tableschema).where(clause)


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
        
        else:
            raise TypeError