from abc import ABC, abstractmethod
from typing import Iterator, Sequence, Self, Any

from sqlengine._db.connection import BasicManager
from sqlengine._core.schema import Schema
from sqlengine._db.fetch import Fetch
from sqlengine._types import SqlValue
from sqlengine._sql.query import SelectQuery

from .clause import ClauseProtocol


class BasicStatement(ABC):
    """
    Statement object that helps you build queries and execute them
    """
    
    @property
    @abstractmethod
    def _where(self) -> ClauseProtocol | None: ...


    def __init__(self, connection : BasicManager, tableschema : Schema) -> None:
        self._tableschema = tableschema
        self._connection  = connection


    def _rwhere(self) -> tuple[str, tuple[SqlValue, ...]] | None:
        """ Resolves where clause """
        if self._where is None:
            return None
        return self._where.build()



class BasicSelect[T, *Ts](BasicStatement, ABC):

    _limit : tuple[int, int | None] | None

    @property
    @abstractmethod
    def _having(self) -> ClauseProtocol | None: ...

    
    @abstractmethod
    def order_by(self, *args, **kwargs) -> Self: ...

    
    @abstractmethod
    def group_by(self, *columns) -> Self: ...


    @abstractmethod
    def limit(self, limit : int, offset : int | None = None) -> Self: ...


    @abstractmethod
    def __call__(self, *args) -> "BasicSelect":  ...

    
    @abstractmethod
    def _rcols(self) -> Sequence[str]:
        """ Resolves column names """


    @abstractmethod
    def _rgroups(self) -> Sequence[str]:
        """ Resolves group by column names """


    @abstractmethod
    def _rorder(self) -> Sequence[tuple[str, bool]]:
        """ Resolves order by """


    def _rhaving(self) -> tuple[str, tuple[SqlValue, ...]] | None:
        """ Resolves having clause """
        if self._having is None:
            return None
        return self._having.build()


    def _build_query(self) -> tuple[str, tuple[SqlValue, ...]]:

        builder = SelectQuery(
            self._tableschema["tablename"]
        )\
            .set_cols(self._rcols())\
            .set_where(self._rwhere())\
            .set_group(self._rgroups())\
            .set_having(self._rhaving())\
            .set_order(self._rorder())\
            .set_limit(self._limit)

        return builder.get_query()


    @property
    def fetch(self) -> Fetch[T, *Ts]:
        query, args = self._build_query()
        return Fetch[T, *Ts](query, *args, connection_manager=self._connection)


    def _repr_html_(self):
        return self.fetch._repr_html_()


    def __repr__(self) -> str:
        return repr(self.fetch)


    def __iter__(self) -> Iterator[tuple[T, *Ts]]:
        """ 
        Select statement rows iterator, same as `fetch.iter()`.
        Requires an open transaction.

        Example:
        
        ```python
        with table.transaction():
            for row in table.select.where.gt("Age", 30):
                process_row(row)
        ```
        """
        return iter(self.fetch)