from typing import Any, Self

from ...base import BasicDelete
from ..clause import Clause, Plain


class DeleteTyped(BasicDelete[Clause[Any]]):

    def where(self, clause : Clause[Plain]) -> Self:
        """ Delete only rows that match the clause """
        self._where = clause
        return self
