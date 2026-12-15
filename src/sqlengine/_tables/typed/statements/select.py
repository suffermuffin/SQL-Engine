from typing import Self, Any

from sqlengine._types import SqlValue
from sqlengine._core.schema import Schema
from sqlengine._db.connection import BasicManager
from sqlengine._db.fetch import Fetch
from sqlengine._sql.query import SelectQuery

from .statement import StatementTyped
from ..column import Column, AgrColumn, _BasicCol
from ..clause import Plain, Aggregate
from sqlengine._tables.base.statements import BasicSelect


class SelectTyped[T, *Ts](StatementTyped, BasicSelect[T, *Ts]):

    
    def __init__(self, connection: BasicManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)
        self._columns  : tuple[_BasicCol[Any, Plain | Aggregate], ...]   = ()
        self._group_by : tuple[Column, ...]            = ()
        self._order    : dict[Column | AgrColumn, bool]   = {}
        self._limit    : tuple[int, int | None] | None = None


    def __call__(self, *columns : _BasicCol) -> Self:
        self._columns = columns
        return self


    def order_by(self, column : Column | AgrColumn, ascending : bool = True) -> Self:
        self._order[column] = ascending
        return self


    def group_by(self, *columns : Column):
        self._group_by = columns
        return self


    def limit(self, limit : int, offset : int | None = None) -> Self:
        self._limit = (limit, offset)
        return self
    

    def _rcols_str(self) -> list[str]:
        return [col.name for col in self._columns]

    
    def _rgroups(self) -> list[str]:
        return [col.name for col in self._group_by]

    
    def _rclause(self) -> tuple[str, tuple[SqlValue, ...]] | None:
        if self._clause is None:
            return None
        return self._clause.build()

    
    def _rorder(self) -> list[tuple[str, bool]]:
        return [(col.name, is_asc) for col, is_asc in self._order.items()]


    def _build(self) -> tuple[str, tuple[SqlValue, ...]]:

        builder = SelectQuery(self._tableschema["tablename"])

        builder\
            .set_cols(self._rcols_str())\
            .set_where(self._rclause())\
            .set_group_by(self._rgroups())\
            .set_order(self._rorder())\
            .set_limit(self._limit)

        return builder.get_query()


    @property
    def fetch(self):
        query, args = self._build()
        return Fetch[T, *Ts](query, *args, connection_manager=self._connection)