import logging
from typing import Any
from collections.abc import Sequence

from sqlengine._sql import gen as sql
from sqlengine._types import SqlValue
from sqlengine.exceptions import SqlEngineError, TableIndexError

from ..base import BasicMixin
from ._routines import get_dunders
from .statements import DeleteBare, SelectBare, UpdateBare

logger = logging.getLogger("sqlengine")


class SqlTableMixinBare[T : SqlValue, *Ts](BasicMixin[T, *Ts], abstract=True):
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

    @classmethod
    def _build_schema(cls) -> None:
        dunders = get_dunders(cls)
        cls.__tablename__ = dunders["tablename"]
        cls.__colnames__  = dunders["colnames"]
        cls.__primary__   = dunders["primary"]
        cls.__sqltypes__  = dunders["sqltypes"]
        cls.__pytypes__   = dunders["pytypes"]

    
    def __getitem__(self, key : str | tuple[str, ...]) -> SelectBare[Any, *tuple[Any, ...]]:
        """
        Select columns by their names. Unlike `select`, accepts only names of
        the declared columns and not any SQL expression

        Example:

        ```python
        table["Name", "Salary"].where.gt("Salary", 100).then.fetch.all()
        ```
        """
        names = key if isinstance(key, tuple) else (key, )

        if not names:
            raise TableIndexError("Key in `__getitem__` is an empty tuple, expected at least one column name")

        for name in names:
            if not isinstance(name, str):
                raise TableIndexError(
                    "Keys in `__getitem__` must be column names of type `str`, "
                    f"got {name!r} of type `{type(name).__name__}`"
                )

        try:
            columns = sql.resolve_columns(names, self.colnames)
        except SqlEngineError as e:
            raise TableIndexError(str(e)) from e

        return self.select(*columns)


    def insert(
        self,
        *args : *tuple[T, *Ts],
        on_conflict : sql.OnConflict = "error",
        target : Sequence[str] | None = None,
        update : Sequence[str] | None = None,
    ) -> None:

        query = self._insert_query(
            on_conflict, target, update
        )

        self.connection.execute(query, *args)


    def insertmany(
        self,
        rows : Sequence[tuple[T, *Ts]],
        on_conflict : sql.OnConflict = "error",
        target : Sequence[str] | None = None,
        update : Sequence[str] | None = None,
    ) -> None:

        query = self._insert_query(
            on_conflict, target, update
        )

        self.connection.executemany(query, rows)
    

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
    def select(self) -> SelectBare[T, *Ts]:
        """ 
        SELECT statement builder and fetcher

        Example:
        
        ```python
        table.select("Email").where.eq("SupportRepId", 3).then.aggregate("COUNT").fetch.scalar()
        ```
        """
        return SelectBare(self.connection, self.schema)
    
