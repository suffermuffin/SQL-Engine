from typing import Any, Self

from sqlengine.exceptions import SqlEngineError

from ...base import BasicUpdate
from ..clause import Setter, Clause, Plain, IsNull, Equals


class UpdateTyped(BasicUpdate[Clause[Any]]):

    def where(self, clause : Clause[Plain]) -> Self:
        """ Update only rows that match the clause """
        self._where = clause
        return self


    def __call__(self, *setters : Setter) -> Self:
        """ Set values to columns, e.g. `update(table.name == "new")` """

        if not all(
            isinstance(setter, (IsNull, Equals)) and setter.op in ("=", "IS NULL")
            for setter in setters
        ):
            raise SqlEngineError(
                "In `__call__` all setters have to be products of `__eq__` operator"
            )

        for setter in setters:
            clause, args = (
                setter.build() if isinstance(setter, Equals)
                else (f"{setter.col.name} = ?", (None, ))
            )
            self._set_cols.append(clause)
            self._set_args.extend(args)

        return self
