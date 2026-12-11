from abc import ABC, abstractmethod

from sqlengine._common.connection import BasicConnectionManager
from sqlengine._common.types import Schema, SqlValue

from ...base.statements import BasicStatement
from ..clause import Clause


class StatementTyped(BasicStatement, ABC):

    def __init__(self, connection: BasicConnectionManager, tableschema: Schema) -> None:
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
        

    