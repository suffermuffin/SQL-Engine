from ..._common.types import SqlValue
from ..base.table import BasicMixin
from ..._common.repr import to_html

from .column import Column
from ._routines import get_dunders, register_custom_types
from .statements import (
    SelectBuilder,
    UpdateTyped,
    DeleteTyped,
)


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
        return SelectBuilder[T, *Ts](self._connection_manager, self.schema)


    def _repr_html_(self) -> str | None:
        rows = self.select.fetch.many(16)
        return to_html(self.colnames, rows, 15)


    @property
    def delete(self) -> DeleteTyped:
        return DeleteTyped(self._connection_manager, self.schema)


    @property
    def update(self) -> UpdateTyped:
        return UpdateTyped(self._connection_manager, self.schema)
