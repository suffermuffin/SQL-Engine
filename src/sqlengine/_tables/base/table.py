import logging
import warnings
from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal, Self, overload

from sqlengine._core.schema import Schema
from sqlengine._db.connection import BasicManager, ConnectionManager, TransactionManager
from sqlengine._db.copy import copy_table
from sqlengine._db.fetch import Fetch
from sqlengine._sql import gen as sql
from sqlengine._types import SqlValue
from sqlengine._types.adapters import check_register_types
from sqlengine.exceptions import (
    NestedTransactionError,
    SqlEngineError,
    SqlEngineWarning,
    TableIndexError,
    TransactionError,
)

from ._routines import validate_attributes, validate_generic_args
from .statements import BasicDelete, BasicSelect, BasicUpdate

logger = logging.getLogger("sqlengine")


class BasicMixin[T, *Ts](ABC):

    __tablename__ : str
    __colnames__  : tuple[str, ...]
    __sqltypes__  : tuple[str, ...]
    __pytypes__   : tuple[type, ...]
    __primary__   : tuple[str, ...]
    __detect_types__ : int = 0


    def __init_subclass__(cls, *, abstract : bool = False, **kwargs) -> None:
        super().__init_subclass__(**kwargs)

        if abstract:
            return

        cls._build_schema()
        cls.__detect_types__ = int(check_register_types(cls.__pytypes__))

        validate_attributes(cls)
        validate_generic_args(cls)
    
    
    @classmethod
    @abstractmethod
    def _build_schema(cls):
        """ Method that allocates dunder attrs """


    def __init__(
            self, 
            database: str | Path | Literal[":memory:"],
            *,
            create : bool = True,
            **connection_params
        ) -> None:

        self.database = database
        self._connection_manager = ConnectionManager(
            database, **self._merge_params(connection_params)
        )

        if create:
            self.spawn()

    
    @classmethod
    def _merge_params(cls, params: dict) -> dict:
        params = dict(params)
        required = cls.__detect_types__
        if not required:
            return params
        
        if "detect_types" not in params:
            params["detect_types"] = required
        
        elif params["detect_types"] & required != required:
            warnings.warn(
                "Table declares types that need converters, but the provided `detect_types` "
                "lacks `sqlite3.PARSE_DECLTYPES`: those columns will be returned unconverted. "
                "Add `sqlite3.PARSE_DECLTYPES` to `detect_types` or filter `SqlEngineWarning`.",
                SqlEngineWarning,
                stacklevel=3,
            )

        return params


    def _repr_html_(self) -> str | None:
        if not self.exists():
            return None
        return self.select.fetch._repr_html_()
    

    @property
    @abstractmethod
    def update(self) -> BasicUpdate:
        """ UPDATE statement builder and executor """


    @property
    @abstractmethod
    def delete(self) -> BasicDelete:
        """ DELETE statement builder and executor """
    

    @property
    @abstractmethod
    def select(self) -> BasicSelect:
        """ SELECT statement builder and fetcher """
    

    def spawn(self) -> Self:
        """ Create table if not exists """
       
        query = sql.create_table(
            self.__tablename__, self.__colnames__, 
            self.__sqltypes__, self.__primary__
        )

        self._connection_manager.execute(query)
        return self


    def drop(self, confirm : bool = False) -> Self:
        """ Drops table if it exists """
        
        if not confirm:
            raise SqlEngineError("To drop table you have to pass `confirm=True`")
        
        self._connection_manager.execute(sql.drop_table(self.tablename))
        return self


    @contextmanager
    def transaction(self, autocommit: bool = True):
        """ 
        Creates context manager to use class methods in transaction

        Args:
            autocommit (bool = `True`): 
                If `True`, will commit changes at the end of transaction
        """
        
        own = self._connection_manager
        if isinstance(own, TransactionManager):
            raise NestedTransactionError("This table is already in a transaction")

        with own.transaction(autocommit) as tx:
            self._connection_manager = tx
            try:
                yield tx
            finally:
                self._connection_manager = own

            
    def in_transaction(self):
        return self.connection.in_transaction()


    def exists(self) -> bool:
        query = sql.table_exists()
        exists = self.connection.fetchone(
            query, self.tablename
        )
        return exists is not None


    def _insert_query(
            self,
            columns : Sequence[str] | None = None,
            on_conflict: sql.OnConflict = "error",
            target: Sequence[str] | None = None,
            update: Sequence[str] | None = None,
        ) -> str:
        
        if columns is None:
            columns = self.colnames
        
        return sql.insert(
            self.tablename, columns,
            on_conflict=on_conflict,
            target=target or self.primary,
            update=update or [c for c in self.colnames if c not in (target or self.primary)],
        )
        

    @abstractmethod
    def insert(self, *args : Any, **conflict : Any) -> None: ...


    @abstractmethod
    def insertmany(self, *args : Any, **conflict : Any) -> None: ...


    def insertmap(self, **mapping : Any) -> None:
        """
        Insert row in a less strict **kwargs fashion. All the 
        omitted columns will be inserted as None.

        Args:
            **mapping (Mapping[str, SqlValue]): 
                keys are column names and values are the values
                for the one row

        Example:
        >>> table.insertmap(user="Vasya", userid=1337)
        """
        _columns = sql.resolve_columns(mapping.keys(), self.colnames)
        query = self._insert_query(_columns)
        self.execute(query, *mapping.values())

    
    def upsert(self, *args : *tuple[T, *Ts]) -> None:
        """ 
        Upsert (update or insert) single row, resolving conflicts
        via the declared `primary` key
        
        Args:
            **args (SqlValue): Arguments in order of declared __colnames__

        Example:
            ```python
            table = MyTable("mydb.db")
            table.columns # -> ["ID", "Name", "Age"]
            table.upsert(0, "Daniel", 27)
            table.upsert(0, "Daniel", 28)
            ```
        """
        if len(self.primary) < 1:
            raise SqlEngineError(
                "Can't upsert on tables with no `primary` key, use `insert`"
                "with `on_conflict='update'` and specified `target` and `update`"
            )

        query = self._insert_query(on_conflict="update", target=self.primary)
        self.connection.execute(query, *args)


    def get(self, *key : SqlValue) -> tuple[T, *Ts] | None:
        """
        Get single row by its `primary` key

        Args:
            *key (SqlValue): Values of the primary key in order of declared `primary`

        Returns:
            row (tuple[T, *Ts] | None): Found row or `None`

        Example:
            ```python
            table.get(9)
            table.get(3, "test3") # primary key of two columns
            ```
        """
        if len(self.primary) < 1:
            raise TableIndexError("Can't get row from a table without `primary` key")

        if len(key) != len(self.primary):
            raise TableIndexError(
                f"Expected values for primary key {self.primary}, got {len(key)} value(s)"
            )

        where = " AND ".join(f"{sql.quote(col)} = ?" for col in self.primary)
        query = f"SELECT * FROM {sql.quote(self.tablename)} WHERE {where}"
        return Fetch[T, *Ts](query, *key, connection_manager=self.connection).first()


    def execute(self, query : str, *args : Any) -> None:
        """ 
        Execute query on the database connection for inplace mutations
        
        Args:
            query (str):
                SQL query that includes mutational statement
            *args (Any):
                Values for parameterized strings (i.e., `'?'`)
        
        Example:
            ```python
            table.execute("DELETE FROM Users WHERE name IS NULL")
            ```
        """
        self.connection.execute(query, *args)

    
    @overload
    def query(
        self, query : str, *args : SqlValue, returns : None = None
    ) -> Fetch[Any, *tuple[Any, ...]]: ...
    @overload
    def query[RT, *RTs]( # type: ignore[overload-overlap]
        self, query : str, *args : SqlValue, returns : type[tuple[RT, *RTs]]
    ) -> Fetch[RT, *RTs]: ...
    # Only for mypy: it reads `returns=tuple[int]` as `tuple[int, ...]`
    @overload
    def query[RT]( # pyright: ignore[reportOverlappingOverload]
        self, query : str, *args : SqlValue, returns : type[tuple[RT, ...]]
    ) -> Fetch[RT]: ...
    def query(
            self,
            query : str,
            *args : SqlValue,
            returns : type[tuple[Any, ...]] | None = None
        ) -> Fetch[Any, *tuple[Any, ...]]:
        """
        Query table with custom query

        Args:
            query (str):
                SQL query that includes select statement
            *args (SqlValue):
                Values for parameterized strings (i.e., `'?'`)
            returns (type[tuple[RT, *RTs]] | None = `None`):
                Types to cast to return values, if `None` - cast to `tuple[Any, ...]`

        Returns:
            fetch (Fetch[RT, *RTs]):
                Fetch instance from `sqlengine._db.fetch`

        Example:
            ```python
            count, avg = table.query(
                "SELECT COUNT(idx), AVG(height) FROM Users WHERE (name != ? OR name IS NULL)",
                "John",
                returns=tuple[int, float],
            ).one()
            ```
        """
        return Fetch(query, *args, connection_manager=self.connection)
    

    def __str__(self) -> str:
        return (
            f"{self.__class__.__name__}"
            f"(database={self.database}, "
            f"tablename={self.tablename})"
        )


    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}("
            f"database={self.database}, "
            f"tablename={self.tablename}, "
            f"columns={sql.format_list(self.colnames)}, "
            f"types={sql.format_list(self.sqltypes)}, "
            f"primary={sql.format_list(self.primary)})"
        )
    

    def __len__(self) -> int: 
        
        count = self.query(
            f"SELECT COUNT(*) FROM {sql.quote(self.tablename)}",
            returns=tuple[int]
        ).scalar(0)

        return count


    def to_csv(self, filename : str | Path, stream_batch_size : int | None = None) -> None:
        """ Write whole table to a csv file, same as `select.to_csv()` """
        self.select.to_csv(filename, stream_batch_size)


    @overload
    def to_dicts(self, stream_batch_size : None = None) -> list[dict[str, SqlValue]]: ...
    @overload
    def to_dicts(self, stream_batch_size : int) -> Iterator[list[dict[str, SqlValue]]]: ...
    def to_dicts(
            self, stream_batch_size : int | None = None
        ) -> list[dict[str, SqlValue]] | Iterator[list[dict[str, SqlValue]]]:
        """ Convert whole table to pandas friendly format, same as `select.to_dicts()` """
        return self.select.to_dicts(stream_batch_size)


    def to_memory(self) -> Self:
        """
        Copy table to a new in-memory database

        Returns:
            table (Self): Table in memory, its mutations don't affect the original

        Example:
            ```python
            copy = table.to_memory()
            copy.execute("DELETE FROM Users")
            len(table) # original rows are still there
            ```
        """
        return self._copy_to(":memory:")


    def to_disk(self, path : str | Path, *, overwrite : bool = False) -> Self:
        """
        Copy table to a database file

        Args:
            path (str | Path):
                Database file, will be created if it doesn't exist. Other tables in it are not affected
            overwrite (bool = `False`):
                If `True`, replaces the table if it already exists in the file, otherwise raises

        Returns:
            table (Self): Table in the database file

        Example:
            ```python
            table.to_disk("backup.db", overwrite=True)
            ```
        """
        return self._copy_to(path, overwrite)


    def _copy_to(self, database : str | Path, overwrite : bool = False) -> Self:

        if self.in_transaction():
            raise TransactionError("Can't copy table inside a transaction, uncommitted changes would be lost")

        manager = ConnectionManager(database, **self.connection.params)

        try:
            copy_table(self.connection.database, manager.database, self.tablename, overwrite)
        except BaseException:
            manager.close()
            raise

        return self._from_manager(manager)


    @classmethod
    def _from_manager(cls, manager: BasicManager) -> Self:
        obj = cls.__new__(cls)
        obj.database = manager.database
        obj._connection_manager = manager
        return obj


    @property
    def tablename(self) -> str:
        """ Name of the table """
        return self.__tablename__

    
    @property
    def colnames(self) -> tuple[str, ...]:
        """ List of table column names """
        return self.__colnames__

    
    @property
    def sqltypes(self) -> tuple[str, ...]:
        """ List of table column dtypes in SQLite """
        return self.__sqltypes__
    
    
    @property
    def primary(self) -> tuple[str, ...]:
        """ List of table column primary keys """
        return self.__primary__

    
    @property
    def shape(self) -> tuple[int, int]:
        """ Table shape (n_cols, n_rows) """
        return (len(self.colnames), len(self))
    
    
    @property
    def schema(self) -> Schema:
        """ Table schema """

        return Schema({
            "tablename": self.__tablename__,
            "columns"  : self.__colnames__,
            "sqltypes" : self.__sqltypes__,
            "primary"  : self.__primary__
        })
    

    @property
    def connection(self) -> BasicManager:
        """ Access connection manager instance """
        return self._connection_manager
    
