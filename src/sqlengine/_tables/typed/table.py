from sqlengine._types import SqlValue

from ..base.table import BasicMixin
from ._routines import get_dunders
from .column import Column
from .statements import DeleteTyped, SelectBuilder, UpdateTyped
from .statements.select_stubs import SelectBuilder
from .table_stubs import GetItemBuilder


class SqlTableMixinTyped[T : SqlValue, *Ts](GetItemBuilder[T, *Ts], BasicMixin[T, *Ts], abstract=True):

    __columns__ : tuple[Column, ...]

    @classmethod
    def _build_schema(cls) -> None:
        dunders = get_dunders(cls)
        cls.__tablename__ = dunders["tablename"]
        cls.__colnames__  = dunders["colnames"]
        cls.__primary__   = dunders["primary"]
        cls.__sqltypes__  = dunders["sqltypes"]
        cls.__pytypes__   = dunders["pytypes"]
        cls.__columns__   = dunders["columns"]


    @property
    def select(self) -> SelectBuilder[T, *Ts]:
        return SelectBuilder[T, *Ts](self._connection_manager, self.schema)


    @property
    def delete(self) -> DeleteTyped:
        return DeleteTyped(self._connection_manager, self.schema)


    @property
    def update(self) -> UpdateTyped:
        return UpdateTyped(self._connection_manager, self.schema)
