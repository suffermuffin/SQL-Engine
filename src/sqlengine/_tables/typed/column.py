from __future__ import annotations

from typing import Sequence, overload, Literal, Any, Never
from typing_extensions import deprecated

from sqlengine._types import SqlValue
from sqlengine._sql import gen as sql
from sqlengine._types.adapters import pytype_to_sqltype

from .clause import Check, Compare, Predicated


class Column[CT: SqlValue]:

    __hash__ = object.__hash__

    @overload
    def __new__(
        cls, type_: type[CT], *, primary: bool = False, nullable: Literal[False] = False
    ) -> Column[CT]: ...
    @overload
    def __new__(
        cls, type_: type[CT], *, primary: bool = False, nullable: Literal[True]
    ) -> Column[CT | None]: ...
    @overload
    def __new__(
        cls, type_: type[CT], *, primary: bool = False, nullable: bool
    ) -> Column[CT | None]: ...

    def __new__(
        cls, type_: type[CT], *, primary: bool = False, nullable: bool = False
    ) -> Column[Any]:
        return super().__new__(cls)

    def __init__(
            self, 
            type_ : type[CT], 
            *, 
            primary  : bool = False,
            nullable : bool = False

        ) -> None:

        self.type_    = type_
        self.primary  = primary
        self.nullable = nullable
        
        self.sql_type = pytype_to_sqltype(self.type_, self.nullable)
        
        self._name    : str | None  = None
        self.owner    : type | None = None

    @property
    def name(self) -> str:
        if self._name is None:
            raise ValueError
        return self._name

    def __repr__(self) -> str:
        return (
            f"Column({"*" if self.primary else ""}"
            f"{self._name}[{self.type_.__name__}"
            f"{" | None" if self.nullable else ""}])"
        )

    def __set_name__(self, owner: type, name: str) -> None:
        self._name = name
        self.owner = owner
    
    @overload
    def __eq__(self, other: None) ->  Check: ... 
    @overload
    def __eq__(self, other: CT) -> Compare: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __eq__(self, other: object) -> Never: ...

    def __eq__(self, other : CT | None) -> Check | Compare: # type: ignore[override]
        if other is None:
            return Check(self, "IS NULL")
        
        return Compare(self, "=", other)
    
    @overload
    def __ne__(self, other: None) ->  Check: ... 
    @overload
    def __ne__(self, other: CT) -> Compare: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __ne__(self, other: object) -> Never: ...
    def __ne__(self, other: CT | None) -> Check | Compare:  # type: ignore[override]

        if other is None:
            return Check(self, "IS NOT NULL")

        return Compare(self, "!=", other)


    # Ordering against NULL is always NULL in SQL: flag `col > None` etc.
    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __gt__(self, other: None) -> Never: ...
    @overload
    def __gt__(self, other: CT) -> Compare: ...
    def __gt__(self, other : CT | None) -> Compare:  # None reaches Compare, which raises
        return Compare(self, ">", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __ge__(self, other: None) -> Never: ...
    @overload
    def __ge__(self, other: CT) -> Compare: ...
    def __ge__(self, other : CT | None) -> Compare:  # None reaches Compare, which raises
        return Compare(self, ">=", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __lt__(self, other: None) -> Never: ...
    @overload
    def __lt__(self, other: CT) -> Compare: ...
    def __lt__(self, other : CT | None) -> Compare:  # None reaches Compare, which raises
        return Compare(self, "<", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __le__(self, other: None) -> Never: ...
    @overload
    def __le__(self, other: CT) -> Compare: ...
    def __le__(self, other : CT | None) -> Compare:  # None reaches Compare, which raises
        return Compare(self, "<=", other)


    def like(self: Column[str] | Column[str | None], pattern : str) -> Compare:
        return Compare(self, "LIKE", pattern)


    def in_(self, values : Sequence[CT]) -> Predicated:
        placeholders = sql.values_placeholder(len(values))
        return Predicated(self, f"IN {placeholders}", *values)


    def between(self, start : CT, stop : CT) -> Predicated:
        return Predicated(self, f"BETWEEN ? AND ?", start, stop)


    def count(self) -> Column[int]:
        inst = Column(int)
        inst._name = f"COUNT({self.name})"
        return inst


    def max(self) -> Column[CT | None]:
        inst = Column(self.type_, nullable=True)
        inst._name = f"MAX({self.name})"
        return inst


    def min(self) -> Column[CT | None]:
        inst = Column(self.type_, nullable=True)
        inst._name = f"MIN({self.name})"
        return inst

    @overload
    def sum(self: Column[bool] | Column[bool | None]) -> Column[int | None]: ...
    @overload
    def sum[N: (int, float)](self: Column[N] | Column[N | None]) -> Column[N | None]: ...

    def sum(self) -> Column[Any]:
        result_type = int if self.type_ is bool else self.type_
        inst = Column(result_type, nullable=True)
        inst._name = f"SUM({self.name})"
        return inst


    def avg[N : (int, float, bool)](
            self: Column[N] | Column[N | None]
        ) -> Column[float | None]:
        
        inst = Column(float, nullable=True)
        inst._name = f"AVG({self.name})"
        return inst
