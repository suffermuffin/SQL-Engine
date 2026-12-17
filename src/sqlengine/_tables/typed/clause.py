from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from sqlengine._types import SqlValue
from sqlengine.exceptions import SqlEngineError

if TYPE_CHECKING:
    from .column import _Column


class Plain: ...
class Aggregate: ...


class Clause[K: Plain | Aggregate](ABC):

    @property
    def _kind(self) -> K:
        raise NotImplementedError

    @abstractmethod
    def _get_clause(self) -> str: ...
    
    @abstractmethod
    def _get_args(self) -> tuple[SqlValue, ...]: ...

    def get_clause(self) -> str:
        return self._get_clause()

    def get_args(self) -> tuple[SqlValue, ...]:
        return self._get_args()
    
    def __repr__(self) -> str:
        return self.get_clause()

    def __invert__(self) -> Clause:
        return ClauseNot(self)

    def __and__[K2: Plain | Aggregate](self, other: Clause[K2]) -> MultiClause[K | K2]:
        return MultiClause(self, other, "AND")

    def __or__[K2: Plain | Aggregate](self, other: Clause[K2]) -> MultiClause[K | K2]:
        return MultiClause(self, other, "OR")

    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        return self.get_clause(), self.get_args()


class ClauseNot[K: Plain | Aggregate](Clause[K]):

    def __init__(self, original : Clause[K]) -> None:
        self.original = original

    def _get_args(self) -> tuple[SqlValue, ...]:
        return self.original._get_args()

    def _get_clause(self) -> str:
        return f"NOT {self.original._get_clause()}"

    def __invert__(self) -> Clause[K]:
        return self.original
    

class Compare[K: Plain | Aggregate](Clause[K]):
    """ column <op> value: always has a value """
    
    def __init__(self, col: _Column, op: str, value: SqlValue | _Column) -> None:
        from .column import _Column
        
        if value is None:
            raise SqlEngineError("Unexpected `None` in compare operation")

        if isinstance(value, _Column):
            self.placeholder = value.name
            self.value = ()

        else:
            self.placeholder = "?"
            self.value = (value, )
        
        self.col, self.op = col, op

    def _get_clause(self) -> str:
        return f"{self.col.name} {self.op} {self.placeholder}"

    def _get_args(self) -> tuple[SqlValue, ...]:
        return self.value


class Check[K: Plain | Aggregate](Clause[K]):
    """ column <op>: never has a value (IS NULL, IS NOT NULL) """
    
    def __init__(self, col: _Column, op: str) -> None:
        self.col, self.op = col, op

    def _get_clause(self) -> str:
        return f"{self.col.name} {self.op}"

    def _get_args(self) -> tuple[SqlValue, ...]:
        return ()


class Predicated[K: Plain | Aggregate](Clause[K]):
    """ For unusual clause a.k.a. IN/BETWEEN """

    def __init__(self, col: _Column, expression: str, *values : SqlValue) -> None:
        self.col, self.expression, self.values = col, expression, values

    def _get_args(self) -> tuple[SqlValue, ...]:
        return self.values

    def _get_clause(self) -> str:
        return f"{self.col.name} {self.expression}"

        
class MultiClause[K: Plain | Aggregate](Clause[K]):

    def __init__(self, first : Clause, second : Clause, join : str) -> None:
        self.first, self.second, self.join  = first, second, join

    def _get_clause(self):
        return f"({self.first.get_clause()} {self.join} {self.second.get_clause()})"

    def _get_args(self):
        return (*self.first.get_args(), *self.second.get_args())


class Equals[K: Plain | Aggregate](Compare[K]):
    """ col = value; valid in WHERE, and as a setter in UPDATE / INSERT """


class IsNull[K: Plain | Aggregate](Check[K]):
    """ col IS NULL; as a setter it means col = NULL """


type Setter = Equals[Plain] | IsNull[Plain]
