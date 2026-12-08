from sqlengine._common.types import SqlValue
from sqlengine._common.sqlgen import format_list, quote


class SelectQuery:

    def __init__(self, tablename : str) -> None:
        self.tablename = tablename

        self.columns      : tuple[str, ...] | None                  = None
        self.where        : tuple[str | None, tuple[SqlValue, ...]] | None = None
        self.orders       : tuple[tuple[str, bool], ...] | None     = None
        self.limit        : tuple[int, int | None] | None           = None

    
    def set_cols(self, columns : tuple[str, ...] | list[str] | None):
        if columns:
            self.columns = tuple(columns)
        return self


    def set_where(self, clause_args : tuple[str | None, tuple[SqlValue, ...]] | None):
        if clause_args:
            self.where = clause_args
        return self


    def set_order(self, *orders : tuple[str, bool]):
        """ [colname, is_ascending] """
        self.orders = orders
        return self


    def set_limit(self, limit : tuple[int, int | None] | None = None):
        self.limit = limit
        return self

    @property
    def sorted_args(self):
        "where -> limit"
        where  = self.where[1] if self.where is not None else ()
        limits = (v for v in self.limit if v is not None) if self.limit is not None else ()
        return (*where, *limits)


    def rcolumns(self, expression : str):
        if self.columns is None:
            return f"{expression} *"
        columns = format_list([col for col in self.columns], brackets=False)
        return f"{expression} {columns}"


    def rwhere(self, expression : str):
        if self.where is None:
            return expression
        clause = self.where[0]
        return f"{expression} WHERE {clause}"


    def rorder(self, expression : str):
        
        if self.orders is None or len(self.orders) < 1:
            return expression

        orders = [
            f"{col} {'ASC' if is_asc else 'DESC'}"
            for col, is_asc in self.orders
        ]

        fmt_orders = format_list(orders, brackets=False)
        return f"{expression} ORDER BY {fmt_orders}"


    def rlimit(self, expression : str):

        if self.limit is None:
            return expression
        
        offset = self.limit[1]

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
        query = self.rorder(query)
        query = self.rlimit(query)
        args  = self.sorted_args
        return query, args