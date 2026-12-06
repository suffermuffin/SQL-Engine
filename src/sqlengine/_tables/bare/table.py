import logging

from typing  import Any
from typing  import overload

from sqlengine.exceptions import TableIndexError

from sqlengine._common.types import FetchRow, SqlValue

from ._routines import get_dunders, validate_attributes, register_types

from .statements import SelectBare, UpdateBare, DeleteBare
from ..base import BasicMixin


logger = logging.getLogger("sqlengine")


class SqlTableMixinBare(BasicMixin):
    """
    Lightweight wrapper for SQLite3 tables
    
    Args:
        database (str): database filename to connect to. If it does not exists - will create new one first.
            If `":memory:"` is passed, then database will be set in memory and you will have to
            create table manually with `create_table()` method inside `transaction()` block.
        force_drop (bool): If `True` - will drop existing table.
        **connection_params: Params to create connection with. Reference: https://docs.python.org/3/library/sqlite3.html#sqlite3.connect

    Attributes:
        __tablename__ (Optional[str]): Name of the table that will be used in queries. 
            If omitted in inherited class declaration, then it will take the class name.
        __columns__ (list[str]): Column names of the table
        __types__ (list[ColumnType]): Column types of the table
        __primary__ (list[str]): List of primary keys

    Example:
    ```python
    from sqlengine import SqlTableMixin, Primary
    
    class Employees(SqlTableMixin):
        ID       : Primary[int]
        name     : Primary[str]
        surname  : str   | None
        salary   : float | None
        position : str
        
    table = Employees("mydb.sqlite3")
    ```
    """

    def __init_subclass__(cls) -> None:
        dunders = get_dunders(cls)

        cls.__tablename__ = dunders[0]
        cls.__colnames__  = dunders[1]
        cls.__primary__   = dunders[2]
        cls.__sqltypes__  = dunders[3]

        decl_types = dunders[4]

        validate_attributes(cls)

        cls.__detect_types__ = int(register_types(decl_types))
    

    def __str__(self) -> str:
        return f"{self.__class__.__name__}(database={self.database}, tablename={self.tablename})"
    

    def __len__(self) -> int:
        return self.select.aggregate("COUNT").fetch.scalar(default=0)

    
    @overload
    def __getitem__(self, key : tuple[SqlValue, ...] | SqlValue) -> FetchRow: ...
    @overload
    def __getitem__(self, key : slice) -> list[FetchRow]: ...
    
    def __getitem__(
            self, key : tuple[SqlValue, ...] | SqlValue | slice
        ) -> FetchRow | list[FetchRow]:
        """ Get row by primary key """

        if len(self.primary) < 1:
            raise TableIndexError("Can't get item on bare tables without primary keys")


        if len(self.primary) > 1 and not (isinstance(key, tuple) and len(key) == len(self.primary)):
            raise TableIndexError(
                "`key` expected to be a tuple of equal legth to "
                "`primary` for multi index tables"
            )
            
        select = self.select

        
        def resolve_slice(key : slice) -> tuple[int, int, int]:
            
            primary = self.primary[0]

            if key.start is None:
                start = select(primary).aggregate('MIN').fetch.scalar(default=0)
                select.reset()
            else:
                start = key.start

            if key.stop is None:
                stop = select(primary).aggregate('MAX').fetch.scalar(default=0)
                select.reset()
            else:
                stop = key.stop

            if key.step is None:
                step = 1
            else:
                step = key.step

            if not (isinstance(start, int) and isinstance(stop, int)):
                raise TableIndexError(
                    "Looks like like `primary` key "
                    "is not integer type, or you passed non-integer slice"
                )
            
            return start, stop, step
            
        
        if isinstance(key, slice):
            
            primary = self.primary[0]
            start, stop, step = resolve_slice(key)

            if abs(step) == 1:
                _start = min(start, stop)
                _stop  = max(start, stop)
                
                select.order_by(primary, step > 0).where.between(primary, _start, _stop)
                return select.fetch.all()
            
            ids = [i for i in range(start, stop, step)]
  
            select.order_by(primary, step > 0).where.in_(primary, ids)
            return select.fetch.all()
        
        
        if isinstance(key, tuple):

            for col, val in zip(self.primary, key):
                select.where.eq(col, val)

            out = select.fetch.first()

            if out is None:
                raise TableIndexError(f"Key `{key}` is not in the table index")

            return out

        select.where.eq(self.primary[0], key)
        
        out = select.fetch.first()
        
        if out is None:
            raise TableIndexError(f"Key `{key}` is not in the table index")
        
        return out
    

    @property
    def update(self) -> UpdateBare:
        """ 
        UPDATE statement builder and executor 
        
        Example:
        
        ```python
        table.update.set("City", "Karaganda").where.eq("Country", "Czech Republic").then.execute()
        ```
        """
        return UpdateBare(self.connection, self.schema)

    
    @property
    def delete(self) -> DeleteBare:
        """ 
        DELETE statement builder and executor 
        
        Example:
        
        ```python
        table.delete.where.eq("ID", 0).then.execute()
        ```
        """
        return DeleteBare(self.connection, self.schema)
    

    @property
    def select(self) -> SelectBare[Any, *tuple[Any, ...]]:
        """ 
        SELECT statement builder and fetcher

        Example:
        
        ```python
        table.select("Email").where.eq("SupportRepId", 3).then.aggregate("COUNT").fetch.scalar()
        ```
        """
        return SelectBare(self.connection, self.schema)
    
