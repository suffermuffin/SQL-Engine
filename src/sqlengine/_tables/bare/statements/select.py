from collections.abc import Sequence
from typing import Self

from sqlengine._core.schema import Schema
from sqlengine._db.connection import BasicManager

from ...base import BasicSelect
from ..clause import Where
from .statement import StatementBare


class SelectBare[T, *Ts](StatementBare, BasicSelect[T, *Ts]):

    def __init__(self, connection : BasicManager, tableschema : Schema) -> None:
        super().__init__(connection, tableschema)
        
        self._columns   : list[str]                     = []
        self._order     : list[tuple[str, bool]]        = []
        self._group_by  : list[str]                     = []
        self._limit     : tuple[int, int | None] | None = None

        self._having_clause : Where = Where(self)


    @property
    def _having(self) -> Where[Self] | None:
        if len(self._having_clause._clause) < 1:
            return None
        return self._having_clause


    def __call__(self, *columns : str) -> "SelectBare":
        """ Columns selector """
        self._columns.extend(columns)
        return self

    
    def order_by(self, column : str, ascending : bool = True) -> Self:
        """ Order returned rows by provided column """
        self._order.append((column, ascending))
        return self
    

    def group_by(self, *columns : str) -> Self:
        """ Group by provided columns """
        self._group_by.extend(columns)
        return self
    

    def limit(self, limit : int, offset : int | None = None) -> Self:
        """ Limit number of returned rows """
        self._limit = (limit, offset)
        return self


    @property
    def having(self) -> Where[Self]:
        return self._having_clause


    def _rcols(self) -> Sequence[str]:
        return self._columns


    def _rgroups(self) -> Sequence[str]:
        return self._group_by


    def _rorder(self) -> Sequence[tuple[str, bool]]:
        return self._order
    
    
    def _reset(self) -> None:
        self._columns  = []
        self._order    = []
        self._group_by = []
        self._limit    = None
        self._having_clause.reset()


    def _resolve_columns(self) -> list[str]:
        return (
            list(self._tableschema["columns"])
            if len(self._columns) == 0 or "*" in self._columns 
            else self._columns
        )
