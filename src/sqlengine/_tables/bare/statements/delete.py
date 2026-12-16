from typing import Any, Self

from ...base import BasicDelete
from ..clause import Where


class DeleteBare(BasicDelete[Where[Any]]):

    @property
    def where(self) -> Where[Self]:
        """ Where clause builder """
        if self._where is None:
            self._where = Where(self)
        return self._where
