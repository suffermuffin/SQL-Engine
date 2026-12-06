from typing import Self
from abc    import ABC, abstractmethod

from sqlengine._tables.base.statements import BasicStatement
from sqlengine._common.connection import ConnectionManager
from sqlengine._common.types import SqlValue, Schema
from sqlengine.exceptions import SqlEngineError

from ..clause import Where


class StatementBare(BasicStatement, ABC):
    """
    Statement object that helps you build queries and execute them
    """

    def __init__(self, connection : ConnectionManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        
        self._where = Where(self)
        self._custom_query : str | None = None
        self._custom_args  : tuple[SqlValue, ...] = ()
    
    
    def custom_query(self, query : str, *args) -> Self:
        """ Custom query that completely replaces builder's expression """
        self._custom_query = query
        self._custom_args  = args
        return self
    

    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        """ Build complete expression with sorted arguments and operations """
        if self._custom_query:
            return self._custom_query, self._custom_args
        
        where_clause, args = self._where.build()
        query, args = self._build(where_clause, *args)
        return query, args
    

    def reset(self) -> None:
        """ Reset statement to reuse the object """
        self._where.reset()
        self._custom_query = None
        self._custom_args = ()
        self._reset()
    
    
    @property
    def where(self) -> Where[Self]:
        """ Where clause builder """
        return self._where
    
    
    @abstractmethod
    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:
        pass

    
    @abstractmethod
    def _reset(self) -> None:
        pass


    def __repr__(self) -> str:
        query, args = self.build()
        return f"{query} {args}"
    

    def __str__(self) -> str:
        query, _ = self.build()
        return query


    def _repr_html_(self):
        return None


    def __iter__(self):
        raise SqlEngineError("Can iterate only over `Select` statements")
    

class MutationalStatementBare(StatementBare, ABC):
    
    def execute(self) -> None:
        """ Execute built statement """
        query, args = self.build()
        self._connection.execute(query, *args)

        