from abc import ABC, abstractmethod

from ..._common.connection import ConnectionManager
from ..._common.types import Schema
from ..._common.fetch import Fetch


class BasicStatement(ABC):
    """
    Statement object that helps you build queries and execute them
    """

    def __init__(self, connection : ConnectionManager, tableschema : Schema) -> None:
        self._tableschema = tableschema
        self._connection  = connection



class BasicSelect(BasicStatement):

    @property
    @abstractmethod
    def fetch(self) -> Fetch: ...