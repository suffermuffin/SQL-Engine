from typing import Any, Self

from sqlengine._sql import gen as sql
from ...base import BasicSelect
from ..clause import Where


class SelectBare[T, *Ts](BasicSelect[Where[Any], T, *Ts]):

    @property
    def where(self) -> Where[Self]:
        """ Where clause builder """
        if self._where is None:
            self._where = Where(self)
        return self._where


    @property
    def having(self) -> Where[Self]:
        """ Having clause builder """
        if self._having is None:
            self._having = Where(self)
        return self._having


    def __call__(self, *columns : str) -> "SelectBare":
        """ Columns selector: column names, `*` or aggregates like `COUNT(*)`, `SUM(salary)` """
        known = self._tableschema["columns"]
        self._columns.extend(sql.resolve_expression(c, known) for c in columns)
        return self


    def order_by(self, column : str, ascending : bool = True) -> Self:
        """ Order returned rows by provided column or aggregate """
        self._order.append((sql.resolve_expression(column, self._tableschema["columns"]), ascending))
        return self


    def group_by(self, *columns : str) -> Self:
        """ Group by provided columns """
        known = self._tableschema["columns"]
        self._group_by.extend(sql.resolve_expression(c, known) for c in columns)
        return self
