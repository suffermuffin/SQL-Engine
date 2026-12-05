from sqlengine._internal.types import SqlValue
from sqlengine._internal import sqlgen as sql
from sqlengine._internal.base.table import BasicMixin
from sqlengine._internal.base.statements import BasicStatement
from sqlengine._internal.repr import to_html

from .column import Column
from .statement.select import SelectBuilder
from ._routines import get_dunders, register_custom_types

class SqlTableMixinTyped[T : SqlValue, *Ts](BasicMixin[T, *Ts]):

    __columns__ : tuple[Column, ...]

    def __init_subclass__(cls) -> None:
        dunders = get_dunders(cls)

        cls.__tablename__ = dunders[0]
        cls.__columns__   = dunders[1]
        cls.__colnames__  = dunders[2]
        cls.__primary__   = dunders[3]
        cls.__sqltypes__  = dunders[4]

        cls.__detect_types__ = int(register_custom_types(cls.__columns__))



    @property
    def select(self):
        return SelectBuilder[T, *Ts](self.schema, self._connection_manager)

    def _repr_html_(self) -> str | None:
        rows = self.select.fetch.many(16)
        return to_html(self.colnames, rows, 15)

    @property
    def delete(self) -> BasicStatement:
        raise NotImplementedError

    @property
    def update(self) -> BasicStatement:
        raise NotImplementedError
