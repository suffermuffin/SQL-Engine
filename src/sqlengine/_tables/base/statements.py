from abc import ABC, abstractmethod

from ..._common.connection import ConnectionManager
from ..._common.types import Schema
from ..._common.fetch import Fetch
from ..._common import to_html


class BasicStatement(ABC):
    """
    Statement object that helps you build queries and execute them
    """

    def __init__(self, connection : ConnectionManager, tableschema : Schema) -> None:
        self._tableschema = tableschema
        self._connection  = connection


    @property
    def _all_colnames(self) -> tuple[str, ...]:
        return self._tableschema["columns"]



class BasicSelect(BasicStatement):

    @property
    @abstractmethod
    def fetch(self) -> Fetch: ...


    def _repr_html_(self):
        return self.fetch._repr_html_()