from collections.abc import Sequence
from typing import Self

from sqlengine._sql import gen as sql
from sqlengine._types import SqlValue

from ..base import BasicSelect, BasicStatement


class Where[T : BasicStatement]:
    """ Where clause build helper """
    
    def __init__(self, statement : T):
        
        self._statement = statement
        
        self._clause   : list[str] = []
        self._args     : list[SqlValue] = []


    @property
    def then(self) -> T:
        """ Returns upper statement object """
        return self._statement
    
    
    def __call__(self, where_clause : str, *args : SqlValue) -> Self:
        """ Shortcut to custom where clause """
        return self.custom(where_clause, *args)

    
    def _expr(self, column : str) -> str:
        """ Column name or aggregate as a safe SQL expression, see `resolve_expression` """
        return sql.resolve_expression(column, self._statement._tableschema["columns"])


    def op(self, column : str, value : SqlValue, operator : str) -> Self:
        """ Adds operator to the where clause """
        self._clause.append(f"{self._expr(column)} {operator} ?")
        self._args.append(value)
        return self

    
    def join(self, lop : str = "AND") -> Self:
        """ Join previous expression via logical operator `lop` """
        joined = f" {lop} ".join(self._clause)
        self._clause = [f"({joined})"]
        return self

    
    def eq(self, column : str, value : SqlValue) -> Self:
        """ Add `column = value` to the where clause """
        return self.op(column, value, "=")

    
    def neq(self, column : str, value : SqlValue) -> Self:
        """ Add `column != value` to the where clause """
        return self.op(column, value, "!=")
    
    
    def gt(self, column : str, value : SqlValue) -> Self:
        """ Add `column > value` to the where clause """
        return self.op(column, value, ">")
    
    
    def gte(self, column : str, value : SqlValue) -> Self:
        """ Add `column >= value` to the where clause """
        return self.op(column, value, ">=")
    
    
    def lt(self, column : str, value : SqlValue) -> Self:
        """ Add `column < value` to the where clause """
        return self.op(column, value, "<")
    
    
    def lte(self, column : str, value : SqlValue) -> Self:
        """ Add `column <= value` to the where clause """
        return self.op(column, value, "<=")
    
    
    def like(self, column : str, pattern : str) -> Self:
        """ 
        Like operator. Pattern is a SQL wildcard pattern 
        (i.e. `%` for any string, `_` for one character).
        """
        return self.op(column, pattern, "LIKE")
    
    
    def is_null(self, column : str) -> Self:
        """ Add `column IS NULL` to the where clause """
        self._clause.append(f"{self._expr(column)} IS NULL")
        return self
    
    
    def inverted(self) -> Self:
        """ Invert previous where clauses with `NOT` """
        self._clause[-1] = f"NOT ({self._clause[-1]})"
        return self
    
    
    def in_(self, column : str, values : Sequence[SqlValue]) -> Self:
        if isinstance(values, str):
            raise TypeError("Got string as sequence of values in in_, expected tuple/list/etc...")
        placeholder = sql.values_placeholder(len(values))
        self._clause.append(f"{self._expr(column)} IN {placeholder}")
        self._args.extend(values)
        return self
    
    
    def between(self, column : str, start : SqlValue, stop : SqlValue) -> Self:
        self._clause.append(f"{self._expr(column)} BETWEEN ? AND ?")
        self._args.extend((start, stop))
        return self
    
    
    def custom(self, where_clause : str, *args : SqlValue) -> Self:
        """ Add custom where clause (e.g. `where.custom("Age > ? AND Age != ?", 10, 25)`) """
        self._clause.append(where_clause)
        self._args.extend(args)
        return self

    
    def build(self, lop : str = "AND") -> tuple[str, tuple[SqlValue, ...]]:
        where_clause = f" {lop} ".join(self._clause).strip()
        args = tuple(self._args)
        return where_clause, args
    
    
    def reset(self) -> None:
        self._args = []
        self._clause = []

    
    def __str__(self) -> str:
        return self._statement.__str__()

    
    def __repr__(self) -> str:
        return self._statement.__repr__()

    
    def __iter__(self):
        if isinstance(self._statement, BasicSelect):
            return iter(self._statement)
        raise TypeError
    

    def _repr_html_(self) -> str | None:
        if isinstance(self._statement, BasicSelect):
            return self._statement._repr_html_()
        return None
