from typing import Protocol

from sqlengine._types import SqlValue


class ClauseProtocol(Protocol):

    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        """ Finalize clause to (query, *args) """
        ...