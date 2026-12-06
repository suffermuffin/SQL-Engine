from abc import ABC, abstractmethod

from ...._common.connection import ConnectionManager
from ...._common.types import Schema, SqlValue

from ...base.statements import BasicStatement
from ..clause import Clause
from ..column import Column


class StatementTyped(BasicStatement, ABC):

    def __init__(self, connection: ConnectionManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)

        self._clause  : Clause | None = None
        self._columns : tuple[Column, ...] = ()


    def _build_clause(self) -> tuple[str | None, tuple[SqlValue, ...]]:
        if self._clause:
            return self._clause.build()
        return None, ()


    def where(self, clause : Clause):
        self._clause = clause
        return self


    @property
    def selected_colnames(self) -> tuple[str, ...] | None:
        return tuple(col.name for col in self._columns) or None



    @property
    def sel_colnames(self) -> str:
        if len(self._columns) < 1:
            return "*"
        return ", ".join((col.name for col in self._columns))


    @property
    def sel_spelled(self) -> tuple[str, ...]: 
        if len(self._columns) < 1:
            return self._tableschema["columns"]
        return tuple(col.name for col in self._columns)



class MutationalStatementTyped(StatementTyped, ABC):

    @abstractmethod
    def execute(self) -> None:
        ...
        

    