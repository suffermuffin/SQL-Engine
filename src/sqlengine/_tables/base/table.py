import logging
import warnings

from abc import ABC, abstractmethod
from contextlib import contextmanager

from typing  import overload
from typing  import Sequence, Literal, Self, Any
from pathlib import Path

from sqlengine.exceptions import SqlEngineWarning, SqlEngineError, NestedTransactionError
from sqlengine._core.schema import Schema

from sqlengine._db.connection import ConnectionManager, BasicManager, TransactionManager
from sqlengine._db.fetch import Fetch
from sqlengine._sql import gen as sql
from sqlengine._types.adapters import check_register_types
from sqlengine._types import SqlValue

from .statements import BasicSelect, BasicStatement
from ._routines  import validate_attributes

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
            return None

        cls._build_schema()
        cls.__detect_types__ = int(check_register_types(cls.__pytypes__))
        
        validate_attributes(cls)
        
        return None
    
    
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
        return self.select.fetch._repr_html_()
    

    @property
    @abstractmethod
    def update(self) -> BasicStatement:
        """ UPDATE statement builder and executor """


    @property
    @abstractmethod
    def delete(self) -> BasicStatement:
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


    def _insert_columns(self, *args, **kwargs) -> list[str]:
        columns = list(self.colnames[:len(args)])
        columns.extend(sql.resolve_columns(kwargs.keys(), self.colnames))
        return columns


    def insert(self, *args : *tuple[T, *Ts], **kwargs) -> None:
        """ 
        Insert single row

        Args:
            *args (SqlValue): Arguments in order of declared __colnames__
            **kwargs (SqlValue): Column to value mapping

        Example:
            ```python
            table = MyTable("mydb.db")
            table.colnames # -> ["ID", "Name", "Age"]
            table.insert(0, "Daniel", 27)
            table.insert(ID=1, name="Boris", age=26)
            ```
        """
        columns = self._insert_columns(*args, **kwargs)
        query = sql.insert(self.tablename, columns)
        self._connection_manager.execute(query, *args, *kwargs.values())

    
    def upsert(self, *args : *tuple[T, *Ts], **kwargs) -> None:
        """ 
        Upsert (update or insert) single row, resolving conflicts
        via the declared `primary` key
        
        Args:
            **args (SqlValue): Arguments in order of declared __columns__
            **kwargs (SqlValue): Column to value mapping

        Example:
            ```python
            table = MyTable("mydb.db")
            table.columns # -> ["ID", "Name", "Age"]
            table.upsert(0, "Daniel", 27)
            table.upsert(ID=0, age=28)
            ```
        """
        if len(self.primary) < 1:
            raise SqlEngineError("Can't upsert on tables with no `primary` key, use `update`")

        columns = self._insert_columns(*args, **kwargs)
        query = sql.upsert(self.tablename, columns, self.primary)
        self._connection_manager.execute(query, *args, *kwargs.values())

    
    def insertmany(self, rows: Sequence[tuple[T, *Ts]]) -> None:
        """
        Bulk insert multiple rows
        
        Args:
            rows (list[SqlRow]): List of tuples, each tuple contains 
                values for one row in the order of __columns__
        """
        query = sql.insert(self.tablename, self.colnames)
        return self._connection_manager.executemany(query, rows)
    

    def execute(self, query : str, args : tuple[Any, ...] = ()) -> None:
        """ 
        Execute query on the database connection for inplace mutations
        
        Args:
            query (str):
                SQL query that includes mutational statement
            args (tuple[Any, ...] = `()`):
                Values for parameterized strings (i.e., `'?'`)
        
        Example:
            ```python
            table.execute("DELETE FROM Users WHERE name IS NULL")
            ```
        """
        self.connection.execute(query, *args)
        return None

    
    @overload
    def query(
        self, query : str, args : tuple[SqlValue, ...] = (), *, 
        returns : None = None
    ) -> Fetch[tuple[Any, ...]]: ...
    @overload
    def query[RT, *RTs](
        self, query : str, args : tuple[SqlValue, ...] = (), *, 
        returns : type[tuple[RT, *RTs]]
    ) -> Fetch[RT, *RTs]: ...
    def query[RT, *RTs](
            self, 
            query : str, 
            args : tuple[SqlValue, ...] = (), *, 
            returns : type[tuple[RT, *RTs]] | None = None
        ) -> Fetch[RT, *RTs] | Fetch[tuple[Any, ...]]:
        """
        Query table with custom query

        Args:
            query (str):
                SQL query that includes select statement
            args (tuple[SqlValue, ...] = `()`):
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
                ("John",),
                returns=tuple[int, float],
            ).one()
            ```
        """
        return Fetch[RT, *RTs](query, *args, connection_manager=self.connection)
    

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
            f"SELECT COUNT(*) FROM {self.tablename}",
            returns=tuple[int]
        ).scalar(0)

        return count


    @classmethod
    def _from_manager(cls, manager: BasicManager) -> Self:
        obj = cls.__new__(cls)
        obj.database = manager.database
        obj._connection_manager = manager
        return obj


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
    def tablename(self) -> str:
        """ Name of the table """
        return self.__tablename__
    
    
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
    
