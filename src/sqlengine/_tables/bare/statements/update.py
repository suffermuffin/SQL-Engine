from typing import Self

from sqlengine.exceptions import SqlEngineError

from sqlengine._common.types import SqlValue
from sqlengine._common import sqlgen as sql
from sqlengine._common.types import SqlValue
from sqlengine._db.connection import BasicManager
from sqlengine._core.schema import Schema


from .statement import MutationalStatementBare


class UpdateBare(MutationalStatementBare):

    def __init__(self, connection : BasicManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        self._set_clauses : list[str] = []
        self._set_args    : list[SqlValue] = []

    
    def __call__(self, column : str, value : SqlValue) -> Self:
        """ Shortcut to set value to a column """
        return self.set(column, value)


    def set(self, column : str, value : SqlValue) -> Self:
        """ Set value to a column """
        self._set_clauses.append(f"{column} = ?")
        self._set_args.append(value)
        return self


    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:

        if not where_clause:
            raise SqlEngineError("Update statement must have a where clause")

        set_clause = sql.format_list(self._set_clauses, brackets=False)
        query = f"UPDATE {self._tableschema["tablename"]} SET {set_clause} WHERE {where_clause};"
        return query, (*self._set_args, *args)
    
    
    def _reset(self) -> None:
        self._set_clauses = []
        self._set_args = []