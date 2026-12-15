from abc import ABC, abstractmethod

from sqlengine._db.connection import BasicManager
from sqlengine._core.schema import Schema

from sqlengine._tables.base.statements import BasicStatement
from ..clause import Clause, Plain


class StatementTyped(BasicStatement, ABC):

    def __init__(self, connection: BasicManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)

        self._where_clause  : Clause[Plain] | None = None


    @property
    def _where(self) -> Clause[Plain] | None:
        return self._where_clause


    def where(self, clause : Clause[Plain]):
        self._where_clause = clause
        return self



class MutationalStatementTyped(StatementTyped, ABC):

    @abstractmethod
    def execute(self) -> None:
        ...
        

    