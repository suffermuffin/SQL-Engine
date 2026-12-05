from typing import Any, cast, overload

from sqlengine._internal.statements import Select
from sqlengine._internal.types import Schema, SqlValue
from sqlengine._internal.connection_manager import ConnectionManager
from sqlengine._internal.fetch import Fetch

from .clause import Clause
from ..column import Column
from ...base.statements import BasicSelect


class SelectTyped[T, *Ts](BasicSelect):

    def __init__(self, schema : Schema, connection : ConnectionManager, *columns : Column) -> None:
        self.schema = schema
        self.connection = connection
        self.columns = columns
        self.clause : Clause | None = None

    def where(self, clause : Clause):
        self.clause = clause
        return self

    @property
    def fetch(self):
        tablename = self.schema["tablename"]
        _cols = ", ".join((col.name for col in self.columns)) if len(self.columns) > 0 else "*"
        
        if self.clause:
            clause, args = self.clause.build()
        else:
            clause, args = None, ()

        query = f"SELECT {_cols} FROM {tablename}"
        query += f" {clause}" if clause else ""

        return Fetch[T, *Ts](query, *args, connection_manager=self.connection)



class SelectBuilder[T, *Ts](SelectTyped):

    def __init__(self, schema : Schema, connection : ConnectionManager) -> None:
        super().__init__(schema, connection)


    def where(self, clause: Clause):
        return SelectTyped[T, *Ts](self.schema, self.connection).where(clause)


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
    def __call__(self, *cols: str) -> Select[Any, tuple[Any, ...]]: ...

    def __call__(self, *cols):

        if len(cols) < 1:
            return SelectTyped[T, *Ts](self.schema, self.connection)
        
        if all(isinstance(c, Column) for c in cols):
            return SelectTyped(self.schema, self.connection, *cols)
        
        if all(isinstance(c, str) for c in cols):
            return Select(self.connection, self.schema)(*cols)
        
        else:
            raise TypeError