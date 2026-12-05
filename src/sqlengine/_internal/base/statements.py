from abc import ABC, abstractmethod

from sqlengine._internal.connection_manager import ConnectionManager
from sqlengine._internal.types import Schema
from sqlengine._internal.fetch import Fetch


class BasicStatement(ABC):
    """
    Statement object that helps you build queries and execute them
    """

    def __init__(self, connection : ConnectionManager, tableschema : Schema) -> None:

        self._tableschema = tableschema
        self._connection  = connection



class BasicSelect(BasicStatement, ABC):

    def __init__(self, connection: ConnectionManager, tableschema: Schema) -> None:
        super().__init__(connection, tableschema)

    @property
    @abstractmethod
    def fetch(self) -> Fetch: ...