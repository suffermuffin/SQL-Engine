from collections.abc import Sequence

from sqlengine._types import SqlValue
import sqlengine._sql.gen as sql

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


    def insert(
        self, 
        *args : *tuple[T, *Ts],
        on_conflict : sql.OnConflict = "error",
        target : Sequence[Column] | None = None,
        update : Sequence[Column] | None = None,
    ) -> None:

        query = self._insert_query(
            on_conflict=on_conflict,
            target=[t.name for t in target] if target else None,
            update=[u.name for u in update] if update else None
        )

        self.connection.execute(query, *args)


    def insertmany(
        self, 
        rows : Sequence[tuple[T, *Ts]],
        *,
        on_conflict : sql.OnConflict = "error",
        target : Sequence[Column] | None = None,
        update : Sequence[Column] | None = None,
    ) -> None:

        query = self._insert_query(
            on_conflict=on_conflict,
            target=[t.name for t in target] if target else None,
            update=[u.name for u in update] if update else None
        )

        self.connection.executemany(query, rows)


    @property
    def select(self) -> SelectBuilder[T, *Ts]:
        return SelectBuilder[T, *Ts](self._connection_manager, self.schema)


    @property
    def delete(self) -> DeleteTyped:
        return DeleteTyped(self._connection_manager, self.schema)


    @property
    def update(self) -> UpdateTyped:
        return UpdateTyped(self._connection_manager, self.schema)
