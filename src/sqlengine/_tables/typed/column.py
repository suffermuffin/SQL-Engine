from __future__ import annotations

from typing import Sequence, overload, Literal, Any, Never
from typing_extensions import deprecated

from sqlengine._common.types import SqlValue, is_custom_type
from sqlengine._common import sqlgen as sql

from .clause import Check, Compare, Predicated

_TYPES_MAP : dict[type, str] = { # TODO: unify
    int     : "INTEGER",
    float   : "REAL",
    str     : "TEXT",
    bytes   : "BLOB",
    bool    : "BOOLEAN"
}


def pytype_to_sqltype(type_ : type) -> str:
    if type_ in _TYPES_MAP:
        return _TYPES_MAP[type_]

    if is_custom_type(type_):
        return type_.__name__.upper()

    else:
        raise TypeError(f"{type_.__name__} is unexpected type for `Column`")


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
        self.sql_type = pytype_to_sqltype(self._type)

    @property
    def name(self) -> str:
        if self._name is None:
            raise ValueError
        return self._name

    def __repr__(self) -> str:
        return (
            f"Column({"*" if self.primary else ""}"
            f"{self._name}[{self._type.__name__}"
            f"{" | None" if self.nullable else ""}])"
        )

    def __set_name__(self, owner, name):
        self._name = name
        self.owner = owner
    
    @overload
    def __eq__(self, other: None) ->  Check: ... 
    @overload
    def __eq__(self, other: CT) -> Compare: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __eq__(self, other: object) -> Never: ...

    def __eq__(self, other : CT | None): # type: ignore[override]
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


    def count(self) -> Column[int]:
        inst = Column(int)
        inst._name = f"COUNT({self.name})"
        return inst


    def max(self) -> Column[CT | None]:
        inst = Column(self._type, nullable=True)
        inst._name = f"MAX({self.name})"
        return inst


    def min(self) -> Column[CT | None]:
        inst = Column(self._type, nullable=True)
        inst._name = f"MIN({self.name})"
        return inst