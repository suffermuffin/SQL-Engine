from typing import Self

from sqlengine._types import SqlValue
from sqlengine._sql import gen as sql
from sqlengine._db.connection import BasicManager
from sqlengine._core.schema import Schema

from .statement import MutationalStatementBare


class UpdateBare(MutationalStatementBare):

    def __init__(self, connection : BasicManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        self._upd_cols : list[str] = []
        self._upd_args : list[SqlValue] = []

    
    def __call__(self, column : str, value : SqlValue) -> Self:
        """ Shortcut to set value to a column """
        return self.set(column, value)


    def set(self, column : str, value : SqlValue) -> Self:
        """ Set value to a column """
        self._upd_cols.append(f"{column} = ?")
        self._upd_args.append(value)
        return self


    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:

        tablename = self._tableschema["tablename"]
        setter_clause = sql.format_list(self._upd_cols, brackets=False)
        
        query = f"UPDATE {tablename} SET {setter_clause}"
        query += f" WHERE {where_clause}" if where_clause else ""
        query += ";"

        return query, (*self._upd_args, *args)
    
    
    def _reset(self) -> None:
        self._upd_cols = []
        self._upd_args = []