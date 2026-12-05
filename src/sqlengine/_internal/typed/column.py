from __future__ import annotations

from typing import Sequence, overload, Literal, Any, Never
from typing_extensions import deprecated

from ..types import SqlValue, pytype_to_sqltype
from .. import sqlgen as sql
from .statement.clause import Check, Compare, Predicated


class Column[CT: SqlValue]:

    __hash__ = object.__hash__

    @overload
    def __new__(
        cls, _type: type[CT], *, primary: bool = False, nullable: Literal[False] = False
    ) -> Column[CT]: ...
    @overload
    def __new__(
        cls, _type: type[CT], *, primary: bool = False, nullable: Literal[True]
    ) -> Column[CT | None]: ...
    @overload
    def __new__(
        cls, _type: type[CT], *, primary: bool = False, nullable: bool
    ) -> Column[CT | None]: ...

    def __new__(
        cls, _type: type[CT], *, primary: bool = False, nullable: bool = False
    ) -> Column[Any]:
        return super().__new__(cls)

    def __init__(
            self, _type : type[CT], *, primary : bool = False, nullable : bool = False
        ) -> None:
        self._type    = _type
        self.primary  = primary
        self.nullable = nullable
        self._name    = None
        self.owner    = None
        self.sql_type = pytype_to_sqltype(self._type).removesuffix("NOT NULL").strip()

    @property
    def name(self) -> str:
        if self._name is None:
            raise ValueError
        return self._name

    def __repr__(self) -> str:
        return f"Column({"*" if self.primary else ""}{self._name}[{self._type.__name__}])"

    def __set_name__(self, owner, name):
        self._name = name
        self.owner = owner
    
    @overload
    def __eq__(self, other: CT | None) -> Compare | Check: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __eq__(self, other: object) -> Never: ...

    def __eq__(self, other : CT | None): # type: ignore[override]
        
        if other is None:
            return Check(self, "IS NULL")
        
        return Compare(self, "=", other)
    
    @overload
    def __ne__(self, other: CT | None) -> Compare | Check: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __ne__(self, other: object) -> Never: ...
    def __ne__(self, other: CT | None) -> Clause:  # type: ignore[override]

        if other is None:
            return Check(self, "IS NOT NULL")

        return Compare(self, "!=", other)


    def __gt__(self, other : CT):
        return Compare(self, ">", other)


    def __ge__(self, other : CT):
        return Compare(self, ">=", other)

    
    def __lt__(self, other : CT):
        return Compare(self, "<", other)


    def __le__(self, other : CT):
        return Compare(self, "<=", other)


    def like(self, pattern : str):
        return Compare(self, "LIKE", pattern)


    def in_(self, values : Sequence[CT]):
        placeholders = sql.values_placeholder(len(values))
        return Predicated(self, f"IN {placeholders}", *values)


    def between(self, start : CT, stop : CT):
        return Predicated(self, f"BETWEEN ? AND ?", start, stop)
    