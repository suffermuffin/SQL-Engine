from abc import ABC, abstractmethod

from ..connection_manager import ConnectionManager
from ..types import Schema
from ..fetch import Fetch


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