from typing import Any, Self

from sqlengine.exceptions import SqlEngineError

from ...base import BasicSelect
from ..clause import Aggregate, Clause, Plain
from ..column import AgrColumn, Column, _Column


class SelectTyped[T, *Ts](BasicSelect[Clause[Any], T, *Ts]):

    def where(self, clause : Clause[Plain]) -> Self:
        """ Select only rows that match the clause """
        if self._where is not None:
            raise SqlEngineError("method `where` can be used only once")

        self._where = clause
        return self


    def having(self, clause : Clause[Plain | Aggregate]) -> Self:
        """ Select only groups that match the clause """
        self._having = clause
        return self


    def __call__(self, *columns : _Column) -> Self:
        """ Columns selector """
        self._columns = [col._sql for col in columns]
        return self


    def order_by(self, column : Column | AgrColumn, ascending : bool = True) -> Self:
        """ Order returned rows by provided column """
        self._order.append((column._sql, ascending))
        return self


    def group_by(self, *columns : Column) -> Self:
        """ Group by provided columns """
        self._group_by = [col._sql for col in columns]
        return self
