from abc import ABC, abstractmethod
from typing import Iterator, Any

from sqlengine._common.connection import BasicConnectionManager
from sqlengine._common.types import Schema
from sqlengine._common.fetch import Fetch


class BasicStatement(ABC):
    """
    Statement object that helps you build queries and execute them
    """

    def __init__(self, connection : BasicConnectionManager, tableschema : Schema) -> None:
        self._tableschema = tableschema
        self._connection  = connection


    @property
    def _all_colnames(self) -> tuple[str, ...]:
        return self._tableschema["columns"]



class BasicSelect[T, *Ts](BasicStatement):

    @property
    @abstractmethod
    def fetch(self) -> Fetch[T, *Ts]: ...


    def _repr_html_(self):
        return self.fetch._repr_html_()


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