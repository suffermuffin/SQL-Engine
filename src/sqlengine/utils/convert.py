import csv
import sqlite3

from typing import Generator

from sqlengine._tables.bare import SqlTableMixinBare
from sqlengine._tables.bare.statements import SelectBare as Select
from sqlengine._tables.bare.clause import Where
from sqlengine._core.types import SqlValue
from sqlengine._db.connection import ConnectionManager
from sqlengine.exceptions import OutsideTransactionError, SqlEngineError
from sqlengine._tables.base import BasicMixin


def _get_select(builder : Select | Where[Select] | SqlTableMixinBare) -> Select:
    
    match builder:
        case Where():
            return builder.then
        case SqlTableMixinBare():
            return builder.select
        case Select():
            return builder
        case _:
            raise TypeError(f"Unexpected builder type {type(builder)}")


def to_csv(
        builder : Select | Where[Select] | SqlTableMixinBare, 
        filename : str, 
        stream_batch_size : int | None = None
    ) -> None:
    """ 
    Writes query or whole table to a csv file
    
    Args:
        builder (Select | Where[Select] | SqlTableMixin): Object to convert to csv
        filename (str): Path to write to
        stream_batch_size (int | None): If not None or 0, will stream all rows to csv in batches of provided size
    """
    
    builder = _get_select(builder)

    if builder._aggregate:
        raise SqlEngineError("Aggregated queries are not supported")
    
    if stream_batch_size and not builder._connection.in_transaction():
        raise OutsideTransactionError("To stream to csv you have to keep open the `transaction`")
    
    columns = builder._resolve_columns()
    
    with open(filename, 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(columns)
        
        if not stream_batch_size:
            repr_rows = builder.fetch.all()
            writer.writerows(repr_rows)
            return
        
        for rows in builder.fetch.itermany(stream_batch_size):
            writer.writerows(rows)


def to_dicts(builder : Select | Where[Select] | SqlTableMixinBare) -> list[dict[str, SqlValue]]:
    """ 
    Converts query or whole table to pandas friendly format

    Args:
        builder (Select | Where[Select] | SqlTableMixin): Object to convert to list of dicts

    Returns:
        out (list[dict[str, SqlValue]]): list of rows mappings
    
    Example:

    ```python
    import pandas as pd
    
    df = pd.DataFrame(to_dicts(table))
    ```
    """
    
    builder = _get_select(builder)

    if builder._aggregate:
        raise SqlEngineError("Aggregated queries are not supported")
    
    columns = builder._resolve_columns()
    rows = builder.fetch.all()

    return [dict(zip(columns, row)) for row in rows]


def to_dicts_stream(
        builder : Select | Where[Select] | SqlTableMixinBare, 
        batch_size : int
    ) -> Generator[list[dict[str, SqlValue]], None, None]:
    """
    Converts query or whole table to pandas friendly format and yields it in batches

    Args:
        builder (Select | Where[Select] | SqlTableMixin): Object to convert to list of dicts
        batch_size (int): Size of each yielded batch

    Yields:
        batch (list[dict[str, SqlValue]]): list of rows mappings
    
    Example:

    ```python
    import pandas as pd
    
    df = pd.DataFrame(columns=table.columns)
    
    with table.transaction():
        for batch in to_dicts_stream(table, 100):
            df = pd.concat([df, pd.DataFrame(batch)], axis=0)
    
    df.set_index("ID", inplace=True)
    ```
    """
    
    builder = _get_select(builder)

    if builder._aggregate:
        raise SqlEngineError("Aggregated queries are not supported")
    
    if not builder._connection.in_transaction():
        raise OutsideTransactionError("To stream to csv you have to keep open the `transaction`")
    
    columns = builder._resolve_columns()

    for rows in builder.fetch.itermany(batch_size):
        yield [dict(zip(columns, row)) for row in rows]


def copy_table_to_mem[T: BasicMixin](source: T) -> T:

    if not source.exists():
        raise ValueError(source.tablename)

    mem = ConnectionManager(":memory:", **source.connection.params)
    src = sqlite3.connect(source.database, uri=True)
    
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