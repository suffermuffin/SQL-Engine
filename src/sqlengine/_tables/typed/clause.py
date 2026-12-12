from __future__ import annotations

from typing import TYPE_CHECKING
from abc import ABC, abstractmethod

from sqlengine._core.types import SqlValue

if TYPE_CHECKING:
    from .column import Column


def _quote(value):
    if isinstance(value, str):
        return'"' + value.replace('"', '""') + '"'
    return value


class Clause(ABC):
    @abstractmethod
    def _get_clause(self) -> str: ...
    
    @abstractmethod
    def _get_args(self) -> tuple[SqlValue, ...]: ...
    
    @abstractmethod
    def __repr__(self) -> str: ...

    def __and__(self, other : Clause):
        return MultiClause(self, other, "AND")

    def __or__(self, other : Clause):
        return MultiClause(self, other, "OR")

    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        return f"{self._get_clause()}", self._get_args()


class Compare(Clause):
    """ column <op> value: always has a value """
    def __init__(self, col: Column, op: str, value: SqlValue) -> None:
        
        if value is None:
            raise ValueError("Unexpected `None` in compare operation")
        
        self.col, self.op, self.value = col, op, value

    def __repr__(self) -> str:
        return f"{self.col._name} {self.op} {_quote(self.value)}"

    def _get_clause(self) -> str:
        return f"{self.col._name} {self.op} ?"

    def _get_args(self) -> tuple[SqlValue, ...]:
        return (self.value,)


class Check(Clause):
    """ column <op>: never has a value (IS NULL, IS NOT NULL) """
    def __init__(self, col: Column, op: str) -> None:
        self.col, self.op = col, op

    def __repr__(self) -> str:
        return f"{self.col._name} {self.op}"

    def _get_clause(self) -> str:
        return f"{self.col._name} {self.op}"

    def _get_args(self) -> tuple[SqlValue, ...]:
        return ()


class Predicated(Clause):
    """ For unusual clause a.k.a. IN/BETWEEN """

    def __init__(self, col: Column, expression: str, *values : SqlValue) -> None:
        super().__init__()
        self.col, self.expression, self.values = col, expression, values

    def _get_args(self) -> tuple[SqlValue, ...]:
        return self.values

    def _get_clause(self) -> str:
        return f"{self.col._name} {self.expression}"

    def __repr__(self) -> str:

        if self.expression.count("?") != len(self.values):
            return f"{self.col._name} {self.expression}"
        
        repr_expr = self.expression.replace("?", "{}")\
            .format(*(_quote(v) for v in self.values))
        
        return f"{self.col._name} {repr_expr}"
        

class MultiClause(Clause):

    def __init__(self, first : Clause, second : Clause, join : str) -> None:

        self.first  = first 
        self.second = second 
        self.join   = join


    def __repr__(self) -> str:
        return f"({self.first} {self.join} {self.second})"


    def __or__(self, other: Clause) -> MultiClause:
        return type(self)(self, other, "OR")


    def __and__(self, other: Clause) -> MultiClause:
        return type(self)(self, other, "AND")


    def _get_clause(self):
        return f"({self.first._get_clause()} {self.join} {self.second._get_clause()})"


    def _get_args(self):
        return (*self.first._get_args(), *self.second._get_args())


    def build(self):
        return f"{self._get_clause()}", self._get_args()