from typing import Self
from abc import ABC, abstractmethod

from sqlengine._tables.base.statements import BasicStatement
from sqlengine._db.connection import BasicManager
from sqlengine._types import SqlValue
from sqlengine._core.schema import Schema

from ..clause import Where


class StatementBare(BasicStatement, ABC):
    """
    Statement object that helps you build queries and execute them
    """

    def __init__(self, connection : BasicManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        self._where_clause = Where(self)
    

    def reset(self) -> None:
        """ Reset statement to reuse the object """
        self._where_clause.reset()
        self._reset()
        return None


    @property
    def _where(self) -> Where[Self] | None:
        if len(self._where_clause._clause) < 1:
            return None
        return self._where_clause
    
    
    @property
    def where(self) -> Where[Self]:
        """ Where clause builder """
        return self._where_clause

    
    @abstractmethod
    def _reset(self) -> None: ...


class MutationalStatementBare(StatementBare, ABC):

    @abstractmethod
    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:
        pass

    
    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        """ Build complete expression with sorted arguments and operations """
        where_clause, args = self._where_clause.build()
        query, args = self._build(where_clause, *args)
        return query, args


    def execute(self) -> None:
        """ Execute built statement """
        query, args = self.build()
        self._connection.execute(query, *args)

        