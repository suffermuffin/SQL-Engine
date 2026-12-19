from __future__ import annotations

from abc import ABC
from collections.abc import Sequence
from typing import Any, Literal, Never, overload

from sqlengine._sql import gen as sql
from sqlengine._types import SqlValue
from sqlengine._types.adapters import pytype_to_sqltype
from sqlengine._types.shims import deprecated
from sqlengine._types.utils import assert_str_seq

from .clause import (
    Aggregate, Check, Compare, Plain, Predicated, Equals, IsNull
)


class _Column[CT: SqlValue, K : Plain | Aggregate](ABC):

    __hash__ = object.__hash__

    def __init__(
            self, 
            type_ : type[CT], 
            *, 
            primary : bool = False,
            nullable : bool = False, 
            name : str | None = None,
            **kwargs : str
        ) -> None:

        self.type_    = type_
        self.primary  = primary
        self.nullable = nullable

        self._expr = kwargs.get("expr")
        self._name = name
        self.owner : type | None = None


    @property
    def name(self) -> str:
        if self._name is None:
            raise ValueError("Failed to infer `name` for column")
        return self._name


    @property
    def _sql(self) -> str:
        return self._expr if self._expr else sql.quote(self.name)


    def __repr__(self) -> str:
        return (
            f"Column({"*" if self.primary else ""}"
            f"{self._name}[{self.type_.__name__}"
            f"{" | None" if self.nullable else ""}])"
        )


    @overload # type: ignore[override]
    def __eq__(self, other: None) ->  IsNull[K]: ... 
    @overload
    def __eq__[K2 : Plain | Aggregate](
        self, other: CT | _Column[CT, K2] | _Column[CT | None, K2]
    ) -> Equals[K | K2]: ...
    @overload
    def __eq__[N : SqlValue, K2 : Plain | Aggregate](
        self: _Column[N | None, K], other: _Column[N, K2]
    ) -> Equals[K | K2]: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __eq__(self, other: object) -> object: ...
    def __eq__(self, other) -> Any:
        if other is None:
            return IsNull(self, "IS NULL")
        return Equals(self, "=", other)
    
    
    @overload # type: ignore[override]
    def __ne__(self, other: None) ->  Check[K]: ... 
    @overload
    def __ne__[K2 : Plain | Aggregate](
        self, other: CT | _Column[CT, K2] | _Column[CT | None, K2]
    ) -> Compare[K | K2]: ...
    @overload
    def __ne__[N : SqlValue, K2 : Plain | Aggregate](
        self: _Column[N | None, K], other: _Column[N, K2]
    ) -> Compare[K | K2]: ...
    @overload
    @deprecated("Comparing a column with a value of the wrong type")
    def __ne__(self, other: object) -> object: ...
    def __ne__(self, other) -> Any:
        if other is None:
            return Check(self, "IS NOT NULL")
        return Compare(self, "!=", other)


    # Ordering against NULL is always NULL in SQL: flag `col > None` etc.
    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __gt__(self, other: None) -> Never: ...
    @overload
    def __gt__[K2 : Plain | Aggregate](
        self, other: CT | _Column[CT, K2] | _Column[CT | None, K2]
    ) -> Compare[K | K2]: ...
    def __gt__(self, other : CT | _Column | None) -> Compare:
        return Compare(self, ">", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __ge__(self, other: None) -> Never: ...
    @overload
    def __ge__[K2 : Plain | Aggregate](
        self, other: CT | _Column[CT, K2] | _Column[CT | None, K2]
    ) -> Compare[K | K2]: ...
    def __ge__(self, other: CT | _Column | None) -> Compare:
        return Compare(self, ">=", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __lt__(self, other: None) -> Never: ...
    @overload
    def __lt__[K2 : Plain | Aggregate](
        self, other: CT | _Column[CT, K2] | _Column[CT | None, K2]
    ) -> Compare[K | K2]: ...
    def __lt__(self, other: CT | _Column | None) -> Compare:
        return Compare(self, "<", other)


    @overload
    @deprecated("Ordering comparison with None is always NULL; use `== None` for IS NULL")
    def __le__(self, other: None) -> Never: ...
    @overload
    def __le__[K2 : Plain | Aggregate](
        self, other: CT | _Column[CT, K2] | _Column[CT | None, K2]
    ) -> Compare[K | K2]: ...
    def __le__(self, other: CT | _Column | None) -> Compare:
        return Compare(self, "<=", other)


    def like(
            self: _Column[str, Plain] | _Column[str | None, Plain], pattern : str
        ) -> Compare[Plain]:
        return Compare(self, "LIKE", pattern)


    def in_[K2 : Plain | Aggregate](
            self, values : Sequence[CT | _Column[CT, K2] | _Column[CT | None, K2]]
        ) -> Predicated[K | K2]:

        assert_str_seq(values)

        vals  = []
        stubs = []

        for v in values:
            if isinstance(v, _Column):
                stubs.append(v._sql)
            else:
                stubs.append("?")
                vals.append(v)

        placeholders = sql.format_list(stubs, brackets=True)
        
        return Predicated(self, f"IN {placeholders}", *vals)


    def between(self, start : CT, stop : CT) -> Predicated[K]:
        return Predicated(self, "BETWEEN ? AND ?", start, stop)



class AgrColumn[CT: SqlValue](_Column[CT, Aggregate]):
    """
    Aggregated Column object that implies some restrictions 
    within clause building
    """



class Column[CT: SqlValue](_Column[CT, Plain]):
    """
    Column class to represent one table column for SqlTableMixinTyped

    Args:
        type_ (type[SqlValue]):
            Python type that represents Column type; sqltype is inferred from it
        primary (bool = `False`):
            If `True`, this column will be declared as primary key
        nullable (bool = `False`):
            If `False`, will be declared as `<name> <sqltype> NOT NULL`
        name (str | None = `None`):
            Name of the column in table; if `None`, will be inferred from the owner's
            attribute name

    Example:
        ```python
        class Users(SqlTableMixinTyped[int, str | None]):
            idx   = Column(int, primary=True)
            name_ = Column(str, nullable=True, name="username")
        ```
    """

    @overload
    def __init__[N : SqlValue](
        self: Column[N], type_: type[N], *, primary: bool = False,
        nullable: Literal[False] = False, name : str | None = None
    ) -> None: ...
    @overload
    def __init__[N : SqlValue](
        self: Column[N | None], type_: type[N], *, primary: bool = False,
        nullable: bool, name : str | None = None
    ) -> None: ...
    def __init__(
            self,
            type_: type[Any], *,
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
    

    def count(self) -> AgrColumn[int]:
        """ Aggregate column by `COUNT` """
        return AgrColumn(int, name=self.name, expr=f"COUNT({self._sql})")


    def max(self) -> AgrColumn[CT | None]:
        """ Aggregate column by `MAX` """
        return AgrColumn(
            self.type_, nullable=True, name=self.name, expr=f"MAX({self._sql})"
        )


    def min(self) -> AgrColumn[CT | None]:
        """ Aggregate column by `MIN` """
        return AgrColumn(
            self.type_, nullable=True, name=self.name, expr=f"MIN({self._sql})"
        )


    def avg[N : (int, float, bool)](
            self: Column[N] | Column[N | None]
        ) -> AgrColumn[float | None]:
        """ Aggregate column by `AVG` """
        return AgrColumn(
            float, nullable=True, name=self.name, expr=f"AVG({self._sql})"
        )


    @overload
    def sum( # type: ignore[overload-overlap]
        self: Column[int] | Column[int | None] | Column[bool] | Column[bool | None]
    ) -> AgrColumn[int | None]: ...
    @overload
    def sum(self: Column[float] | Column[float | None]) -> AgrColumn[float | None]: ...
    def sum(self) -> AgrColumn[Any]:
        """ Aggregate column by `SUM` """
        result_type = int if self.type_ is bool else self.type_
        return AgrColumn(
            result_type, nullable=True, name=self.name, expr=f"SUM({self._sql})"
        )


    def total[N : (int, float, bool)](
            self: Column[N] | Column[N | None]
        ) -> AgrColumn[float]:
        """
        Aggregate column by `TOTAL`: same as `SUM`, but always returns a float
        and `0.0` instead of NULL when there are no rows or only NULLs.

        Float result loses precision for sums above 2**53, use `sum` for exact integer sums
        """
        return AgrColumn(float, name=self.name, expr=f"TOTAL({self._sql})")

