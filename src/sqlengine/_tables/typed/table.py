from sqlengine._types import SqlValue
from sqlengine._types.adapters import check_register_types

from ..base.table import BasicMixin

from .column import Column
from .clause import Clause
from ._routines import get_dunders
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

        types = (col.type_ for col in cls.__columns__)
        cls.__detect_types__ = int(check_register_types(types))


    @property
    def select(self):
        return SelectBuilder[T, *Ts](self._connection_manager, self.schema)


    @property
    def delete(self) -> DeleteTyped:
        return DeleteTyped(self._connection_manager, self.schema)


    @property
    def update(self) -> UpdateTyped:
        return UpdateTyped(self._connection_manager, self.schema)


    def __getitem__(self, key : Clause):
        return self.select.where(key).fetch.all()
