from collections.abc import Sequence
from typing import Any, Self

from sqlengine._core.schema import Schema
from sqlengine._db.connection import BasicManager

from ...base.statements import BasicSelect
from ..clause import Aggregate, Clause, Plain
from ..column import AgrColumn, Column, _Column
from .statement import StatementTyped


class SelectTyped[T, *Ts](StatementTyped, BasicSelect[T, *Ts]):

    
    def __init__(self, connection: BasicManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)
        self._columns  : tuple[_Column[Any, Plain | Aggregate], ...] = ()
        self._group_by : tuple[Column, ...]                          = ()
        self._order    : list[tuple[Column | AgrColumn, bool]]       = []
        self._limit    : tuple[int, int | None] | None               = None
        
        self._having_clause   : Clause[Plain | Aggregate] | None  = None

    
    @property
    def _having(self) -> Clause[Plain | Aggregate] | None:
        return self._having_clause

    
    def __call__(self, *columns : _Column) -> Self:
        self._columns = columns
        return self


    def order_by(self, column : Column | AgrColumn, ascending : bool = True) -> Self:
        self._order.append((column, ascending))
        return self


    def group_by(self, *columns : Column) -> Self:
        self._group_by = columns
        return self


    def having(self, clause : Clause[Plain | Aggregate]) -> Self:
        self._having_clause = clause
        return self


    def limit(self, limit : int, offset : int | None = None) -> Self:
        self._limit = (limit, offset)
        return self
    

    def _rcols(self) -> Sequence[str]:
        return [col.name for col in self._columns]

    
    def _rgroups(self) -> Sequence[str]:
        return [col.name for col in self._group_by]

    
    def _rorder(self) -> Sequence[tuple[str, bool]]:
        return [(col.name, is_asc) for col, is_asc in self._order]
