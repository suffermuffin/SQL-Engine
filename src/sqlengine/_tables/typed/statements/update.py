from typing import Self

from sqlengine._common import sqlgen as sql
from sqlengine._db.connection import BasicManager
from sqlengine._common.types import SqlValue
from sqlengine.exceptions import SqlEngineError
from sqlengine._core.schema import Schema

from .statement import MutationalStatementTyped
from ..clause import Compare, Check


class UpdateTyped(MutationalStatementTyped):

    def __init__(self, connection: BasicManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)
        self._setters = ()


    def __call__(self, *setters: Compare | Check) -> Self:
        
        if not all(setter.op in ("=", "IS NULL") for setter in setters):
            raise SqlEngineError(
                "In `__call__` all setters have to be products of `__eq__` operator"
            )
        self._setters = setters
        return self


    def _resolve_setter(self, setter : Compare | Check) -> tuple[str, tuple[SqlValue, ...]]:
        if isinstance(setter, Compare):
            return setter.build()
        return f"{setter.col.name} = ?", (None,)


    def _build_setters(self) -> tuple[list[str], list[SqlValue]]:

        if len(self._setters) < 1:
            raise SqlEngineError(
                "Can't build query for update statement on zero setters"
            )

        upd_cols, upd_args = [], []

        for setter in self._setters:
            clause, arg = self._resolve_setter(setter)
            upd_cols.append(clause)
            upd_args.append(arg[0])

        return upd_cols, upd_args


    def execute(self) -> None:

        clause, args = self._build_clause()
        upd_cols, upd_args = self._build_setters()

        tablename = self._tableschema["tablename"]
        setter_clause = sql.format_list(upd_cols, brackets=False)
        
        query = f"UPDATE {tablename} SET {setter_clause}"
        query += f" WHERE {clause}" if clause else ""
        query += ";"
        
        self._connection.execute(query, *upd_args, *args)