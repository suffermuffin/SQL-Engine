from abc import ABC, abstractmethod

from sqlengine._db.connection import BasicManager
from sqlengine._core.types import SqlValue
from sqlengine._core.schema import Schema

from sqlengine._tables.base.statements import BasicStatement
from ..clause import Clause


class StatementTyped(BasicStatement, ABC):

    def __init__(self, connection: BasicManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)

        self._clause  : Clause | None = None


    def _build_clause(self) -> tuple[str | None, tuple[SqlValue, ...]]:
        if self._clause:
            return self._clause.build()
        return None, ()


    def where(self, clause : Clause):
        self._clause = clause
        return self



class MutationalStatementTyped(StatementTyped, ABC):

    @abstractmethod
    def execute(self) -> None:
        ...
        

    