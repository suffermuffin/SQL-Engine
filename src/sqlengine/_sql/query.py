from typing import Sequence

from sqlengine._types import SqlValue
from sqlengine._sql.gen import format_list, quote


class SelectQuery:

    def __init__(self, tablename : str) -> None:
        self.tablename = tablename

        self._where     : tuple[str, tuple[SqlValue, ...]] | None = None
        self._having    : tuple[str, tuple[SqlValue, ...]] | None = None
        self._limit     : tuple[int, int | None] | None           = None
        self._aggregate : str | None                              = None

        self._columns   : list[str]              = []
        self._orders    : list[tuple[str, bool]] = []
        self._group_by  : list[str]              = []

    
    def set_cols(self, columns : Sequence[str]):
        if isinstance(columns, str):
            raise TypeError("Expected list-like sequence, not `str`")
        
        if columns:
            self._columns.extend(columns)
        
        return self


    def set_where(self, clause_args : tuple[str, tuple[SqlValue, ...]] | None):
        self._where = clause_args
        return self


    def set_group(self, columns : Sequence[str]):
        
        if isinstance(columns, str):
            raise TypeError("Expected list-like sequence, not `str`")

        self._group_by.extend(columns)
        return self


    def set_having(self, clause_args : tuple[str, tuple[SqlValue, ...]] | None):
        self._having = clause_args
        return self


    def set_order(self, orders : Sequence[tuple[str, bool]]):
        """ [colname, is_ascending] """
        self._orders.extend(orders)
        return self


    def set_aggr(self, aggr : str | None): # TODO remove
        self._aggregate = aggr
        return self


    def set_limit(self, limit : tuple[int, int | None] | None):
        self._limit = limit
        return self


    @property
    def sorted_args(self):
        "WHERE -> HAVING -> LIMIT"
        where  = self._where[1]  if self._where  is not None else ()
        having = self._having[1] if self._having is not None else ()
        limits = (v for v in self._limit if v is not None) if self._limit is not None else ()
        return (*where, *having, *limits)


    def rcolumns(self, expression : str):
        if not self._columns:
            columns = "*"
        else:
            columns = format_list([col for col in self._columns], brackets=False)
        
        if not self._aggregate:
            return f"{expression} {columns}"

        return f"{expression} {self._aggregate}({columns})"


    def rwhere(self, expression : str):
        if self._where is None or not self._where[0]:
            return expression
        clause = self._where[0]
        return f"{expression} WHERE {clause}"


    def rgroup(self, expression : str):
        if not self._group_by:
            return expression

        return f"{expression} GROUP BY {format_list(self._group_by, brackets=False)}"


    def rhaving(self, expression : str):
        if self._having is None or not self._having[0]:
            return expression
        clause = self._having[0]
        return f"{expression} HAVING {clause}"


    def rorder(self, expression : str):
        
        if self._orders is None or len(self._orders) < 1:
            return expression

        orders = [
            f"{col} {'ASC' if is_asc else 'DESC'}"
            for col, is_asc in self._orders
        ]

        fmt_orders = format_list(orders, brackets=False)
        return f"{expression} ORDER BY {fmt_orders}"


    def rlimit(self, expression : str):

        if self._limit is None:
            return expression
        
        offset = self._limit[1]

        if offset is None:
            return f"{expression} LIMIT ?"

        return f"{expression} LIMIT ? OFFSET ?"


    def rtablename(self, expression : str):
        return f"{expression} FROM {quote(self.tablename)}"


    def get_query(self):
        query = "SELECT"
        query = self.rcolumns(query)
        query = self.rtablename(query)
        query = self.rwhere(query)
        query = self.rgroup(query)
        query = self.rhaving(query)
        query = self.rorder(query)
        query = self.rlimit(query)
        args  = self.sorted_args
        return query, args