import os
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager

from sqlengine._db.connection import ConnectionManager, TransactionManager
from sqlengine._tables.base import BasicMixin
from sqlengine.exceptions import NestedTransactionError, SqlEngineError


def _db_key(table: BasicMixin) -> object:
    """ Identifies the database a table lives in """
    if table.database == ":memory:":
        return id(table._connection_manager)
    return os.path.realpath(table.database)


@contextmanager
def shared_transaction(*tables: BasicMixin, autocommit: bool = True) -> Generator[TransactionManager]:
    """
    Run operations on several tables of one database in a single transaction.

    Args:
        *tables: tables to include; they must live in the same database
        autocommit: commit at the end of the block (otherwise discard)
    """

    if not tables:
        raise ValueError("Pass at least one table")

    if len({_db_key(t) for t in tables}) > 1:
        raise SqlEngineError(
            "All tables must be in the same database: "
            "SQLite can't commit a transaction atomically across database files"
        )

    owners = [t._connection_manager for t in tables]
    busy = [str(t) for t, m in zip(tables, owners) if not isinstance(m, ConnectionManager)]

    if busy:
        raise NestedTransactionError(f"Tables {busy} are already in a transaction")

    params = dict(owners[0].params)
    params["detect_types"] = 0
    
    for m in owners:
        params["detect_types"] |= m.params.get("detect_types", 0)

    with TransactionManager(owners[0].database, autocommit, **params) as tx:
        for t in tables:
            t._connection_manager = tx
        try:
            yield tx
        finally:
            for t, own in zip(tables, owners):
                t._connection_manager = own


def copy_table_to_mem[T: BasicMixin](source: T) -> T:

    if not source.exists():
        raise ValueError(source.tablename)

    mem = ConnectionManager(":memory:", **source.connection.params)
    src = sqlite3.connect(source.connection.database, uri=True)
    
    try:
        (ddl,) = src.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (source.tablename,)
        ).fetchone()

        index_ddls = [
            sql for (sql,) in src.execute(
                "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name=? AND sql IS NOT NULL",
                (source.tablename,),
            )
        ]

        mem.execute(ddl)
        src.execute("ATTACH DATABASE ? AS mem", (mem.database,))
        with src:
            src.execute(f"INSERT INTO mem.{source.tablename} SELECT * FROM main.{source.tablename}")
        for sql in index_ddls:
            mem.execute(sql)
    finally:
        src.close()

    return source._from_manager(mem)