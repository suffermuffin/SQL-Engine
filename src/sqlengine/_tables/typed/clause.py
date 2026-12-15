from __future__ import annotations

from typing import TYPE_CHECKING, Self
from abc import ABC, abstractmethod

from sqlengine._types import SqlValue

if TYPE_CHECKING:
    from .column import Column


def _quote(value):
    if isinstance(value, str):
        return'"' + value.replace('"', '""') + '"'
    return value


class Clause(ABC):

    def __init__(self) -> None:
        super().__init__()
        self.not_ = ""

    @abstractmethod
    def _get_clause(self) -> str: ...
    
    @abstractmethod
    def _get_args(self) -> tuple[SqlValue, ...]: ...


    def get_clause(self) -> str:
        return f"{self.not_}{self._get_clause()}"

    def get_args(self) -> tuple[SqlValue, ...]:
        return self._get_args()
    
    def __repr__(self) -> str:
        return self.get_clause()

    def __invert__(self):
        self.not_ = "NOT "
        return self
    

    def __and__(self, other : Clause):
        return MultiClause(self, other, "AND")

    def __or__(self, other : Clause):
        return MultiClause(self, other, "OR")

    def build(self) -> tuple[str, tuple[SqlValue, ...]]:
        return f"{self.not_}{self._get_clause()}", self._get_args()


class Compare(Clause):
    """ column <op> value: always has a value """
    def __init__(self, col: Column, op: str, value: SqlValue | Column) -> None:
        super().__init__()
        from .column import Column
        
        if value is None:
            raise ValueError("Unexpected `None` in compare operation")

        self.placeholder = "?"

        if isinstance(value, Column):
            self.placeholder = value.name
            self.value = ()

        else:
            self.value = (value, )
        
        self.col, self.op = col, op


    def _get_clause(self) -> str:
        return f"{self.col._name} {self.op} {self.placeholder}"

    def _get_args(self) -> tuple[SqlValue, ...]:
        return self.value


class Check(Clause):
    """ column <op>: never has a value (IS NULL, IS NOT NULL) """
    def __init__(self, col: Column, op: str) -> None:
        super().__init__()
        self.col, self.op = col, op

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

        

class MultiClause(Clause):

    def __init__(self, first : Clause, second : Clause, join : str) -> None:
        super().__init__()

        self.first  = first 
        self.second = second 
        self.join   = join


    def __or__(self, other: Clause) -> MultiClause:
        return MultiClause(self, other, "OR")


    def __and__(self, other: Clause) -> MultiClause:
        return MultiClause(self, other, "AND")


    def _get_clause(self):
        return f"({self.first.get_clause()} {self.join} {self.second.get_clause()})"


    def _get_args(self):
        return (*self.first.get_args(), *self.second.get_args())
