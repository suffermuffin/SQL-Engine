from __future__ import annotations

from typing import Sequence, overload, Literal, Any, Never
from typing_extensions import deprecated
from abc import ABC

from sqlengine._types import SqlValue
from sqlengine._sql import gen as sql
from sqlengine._types.adapters import pytype_to_sqltype

from .clause import Check, Compare, Predicated


class _BasicCol[CT](ABC):

    def __init__(
            self, type_ : type[CT], *, primary : bool = False,
            nullable : bool = False, name : str | None = None,
        ) -> None:

        self.type_    = type_
        self.primary  = primary
        self.nullable = nullable
        
        self._name = name
        self.owner : type | None = None


    @property
    def name(self) -> str:
        if self._name is None:
            raise ValueError("Failed to infer `name` for column")
        return self._name


    def __repr__(self) -> str:
        return (
            f"Column({"*" if self.primary else ""}"
            f"{self._name}[{self.type_.__name__}"
            f"{" | None" if self.nullable else ""}])"
        )


# TODO: Unfortunately, HAVING can have agregated comparison
class AgrCol[T](_BasicCol[T]): 
    pass


class Column[CT: SqlValue](_BasicCol[CT]):

    __hash__ = object.__hash__

    @overload
    def __new__(
        cls, type_: type[CT], *, primary: bool = False, 
        nullable: Literal[False] = False, name : str | None = None
    ) -> Column[CT]: ...
    @overload
    def __new__(
        cls, type_: type[CT], *, primary: bool = False, 
        nullable: Literal[True], name : str | None = None
    ) -> Column[CT | None]: ...
    @overload
    def __new__(
        cls, type_: type[CT], *, primary: bool = False, 
        nullable: bool, name : str | None = None
    ) -> Column[CT | None]: ...
    def __new__(cls, *args, **kwargs) -> Column[Any]:
        return super().__new__(cls)
    

    def __init__(
            self, 
            type_: type[CT], *, 
            primary: bool = False, 
            nullable: bool = False, 
            name: str | None = None
        ) -> None:
        super().__init__(type_, primary=primary, nullable=nullable, name=name)
        self.sql_type = pytype_to_sqltype(self.type_, self.nullable)


    def __set_name__(self, owner: type, name: str) -> None:
        if self._name is None:
            self._name = name
        self.owner = owner
    

    @overload
    def __eq__(self, other: None) ->  Check: ... 
    @overload
    def __eq__(self, other: CT) -> Compare: ...
    @overload
    def __eq__(self, other: Column) -> Compare: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __eq__(self, other: object) -> Never: ...
    def __eq__(self, other) -> Check | Compare: 
        if other is None:
            return Check(self, "IS NULL")
        
        return Compare(self, "=", other)
    
    @overload
    def __ne__(self, other: None) ->  Check: ... 
    @overload
    def __ne__(self, other: CT) -> Compare: ...
    @overload
    def __ne__(self, other: Column) -> Compare: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __ne__(self, other: object) -> Never: ...
    def __ne__(self, other) -> Check | Compare:

        if other is None:
            return Check(self, "IS NOT NULL")

        return Compare(self, "!=", other)


    # Ordering against NULL is always NULL in SQL: flag `col > None` etc.
    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __gt__(self, other: None) -> Never: ...
    @overload
    def __gt__(self, other: CT | Column) -> Compare: ...
    def __gt__(self, other : CT | Column | None) -> Compare:
        return Compare(self, ">", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __ge__(self, other: None) -> Never: ...
    @overload
    def __ge__(self, other: CT | Column) -> Compare: ...
    def __ge__(self, other: CT | Column | None) -> Compare:
        return Compare(self, ">=", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __lt__(self, other: None) -> Never: ...
    @overload
    def __lt__(self, other: CT | Column) -> Compare: ...
    def __lt__(self, other: CT | Column | None) -> Compare:
        return Compare(self, "<", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __le__(self, other: None) -> Never: ...
    @overload
    def __le__(self, other: CT | Column) -> Compare: ...
    def __le__(self, other: CT | Column | None) -> Compare:
        return Compare(self, "<=", other)


    def like(self: Column[str] | Column[str | None], pattern : str) -> Compare:
        return Compare(self, "LIKE", pattern)


    def in_(self, values : Sequence[CT | Column]) -> Predicated:

        vals = []
        stubs = []

        for v in values:
            if isinstance(v, Column):
                stubs.append(v.name)
            else:
                stubs.append("?")
                vals.append(v)

        placeholders = sql.format_list(stubs, brackets=True)
        
        return Predicated(self, f"IN {placeholders}", *vals)


    def between(self, start : CT, stop : CT) -> Predicated:
        return Predicated(self, f"BETWEEN ? AND ?", start, stop)


    def count(self) -> AgrCol[int]:
        return AgrCol(int, name=f"COUNT({self.name})")


    def max(self) -> AgrCol[CT | None]:
        return AgrCol(self.type_, nullable=True, name=f"MAX({self.name})")


    def min(self) -> AgrCol[CT | None]:
        return AgrCol(self.type_, nullable=True, name=f"MIN({self.name})")


    def avg[N : (int, float, bool)](
            self: Column[N] | Column[N | None]
        ) -> AgrCol[float | None]:
        return AgrCol(float, nullable=True, name=f"AVG({self.name})")


    @overload
    def sum(
        self: Column[bool] | Column[bool | None]
    ) -> AgrCol[int | None]: ...
    @overload
    def sum[N: (int, float)](
        self: Column[N] | Column[N | None]
    ) -> AgrCol[N | None]: ...
    def sum(self) -> AgrCol[Any]:
        result_type = int if self.type_ is bool else self.type_
        return AgrCol(result_type, nullable=True, name=f"SUM({self.name})")

