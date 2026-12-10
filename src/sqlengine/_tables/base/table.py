import logging
import sqlite3
import warnings

from abc import ABC, abstractmethod

from typing  import Sequence, Literal, Any, Self
from pathlib import Path

from sqlengine.exceptions import SqlEngineWarning, OutsideTransactionError
from sqlengine._common.types import Schema

from sqlengine._common import ConnectionManager, to_html
from sqlengine._common import sqlgen as sql

from .statements import BasicSelect, BasicStatement

logger = logging.getLogger("sqlengine")


class BasicMixin[T, *Ts](ABC):

    __tablename__ : str
    __colnames__  : tuple[str, ...]
    __sqltypes__  : tuple[str, ...]
    __primary__   : tuple[str, ...]
    __detect_types__ : int = 0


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

        if create and not self.database == ":memory:":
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
        
        if self.database == ":memory:" and not self.in_transaction():
            return None
        
        rows = self.select.fetch.many(15)
        return to_html(self.colnames, rows, 16)
    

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

        if not self.connection.in_transaction() \
            and self.database == ":memory:":

            raise OutsideTransactionError(
                "Creating table in ':memory:' "
                "database outside transaction "
                "has no effect"
            )
       
        query = sql.create_table(
            self.__tablename__, self.__colnames__, 
            self.__sqltypes__, self.__primary__
        )

        self._connection_manager.execute(query)
        return self


    def drop(self, confirm : bool = False) -> Self:
        """ Drops table if it exists """
        
        if not confirm:
            raise ValueError("To drop table you have to pass `confirm=True`")
        
        self._connection_manager.execute(sql.drop_table(self.tablename))
        return self
    

    def transaction(self, autocommit : bool = True):
        """ 
        Creates context manager to use class methods in transaction

        Args:
            autocommit (bool): If `True`, will commit changes at the end of transaction
        """
        return self._connection_manager.transaction(autocommit)


    def in_transaction(self):
        return self.connection.in_transaction()


    def exists(self) -> bool:
        query = sql.table_exists()
        exists = self.connection._fetch(
            query, (self.tablename, ), "fetchone"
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
            *args (SqlValue): Arguments in order of declared __columns__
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
        query = sql.insert_row(self.tablename, columns)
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
        table.upsert(ID=0, age=21)
        ```
        """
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
        query = sql.insert_row(self.tablename, self.colnames)
        return self._connection_manager.executemany(query, rows)
    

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
        count = self.connection._fetch(
            f"SELECT COUNT(*) FROM {self.tablename}", (), method="fetchone"
        )

        if count is None:
            raise ValueError("Unreachable")

        return count[0]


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
    def connection(self) -> ConnectionManager:
        """ Access connection manager instance """
        return self._connection_manager
    

    @property
    def tx_connection(self) -> sqlite3.Connection:
        """ Access connection while in transaction """
        return self._connection_manager.tx_conn


    @property
    def tx_cursor(self) -> sqlite3.Cursor:
        """ Access cursor while in transaction """
        return self._connection_manager.tx_cursor
    

    @property
    def connection_params(self) -> dict[str, Any]:
        """ Connection parameters used in connection creation """
        return self._connection_manager.connection_params

    
    @connection_params.setter
    def connection_params(self, value : dict[str, Any]) -> None:
        self._connection_manager.connection_params = value
    
    
