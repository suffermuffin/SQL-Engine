from typing import Any, Self

from sqlengine._sql import gen as sql
from sqlengine._types import SqlValue

from ...base import BasicUpdate
from ..clause import Where


class UpdateBare(BasicUpdate[Where[Any]]):

    @property
    def where(self) -> Where[Self]:
        """ Where clause builder """
        if self._where is None:
            self._where = Where(self)
        return self._where


    def __call__(self, column : str, value : SqlValue) -> Self:
        """ Shortcut to set value to a column """
        return self.set(column, value)


    def set(self, column : str, value : SqlValue) -> Self:
        """ Set value to a column """
        [col] = sql.resolve_columns([column], self._tableschema["columns"])
        self._set_cols.append(f"{sql.quote(col)} = ?")
        self._set_args.append(value)
        return self
