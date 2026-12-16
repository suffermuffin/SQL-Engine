import csv
from collections.abc import Generator
from typing import Any

from sqlengine._tables.bare.clause import Where
from sqlengine._tables.base import BasicMixin, BasicSelect
from sqlengine._types import SqlValue

type Convertible = BasicSelect | Where[Any] | BasicMixin


def _get_select(builder : Convertible) -> BasicSelect:
    
    if isinstance(builder, Where):
        builder = builder.then

    if isinstance(builder, BasicMixin):
        return builder.select

    if isinstance(builder, BasicSelect):
        return builder

    raise TypeError(f"Unexpected builder type {type(builder)}")


def to_csv(
        builder : Convertible, 
        filename : str, 
        stream_batch_size : int | None = None
    ) -> None:
    """ 
    Writes query or whole table to a csv file
    
    Args:
        builder (BasicSelect | Where | BasicMixin): Table or select statement to convert to csv
        filename (str): Path to write to
        stream_batch_size (int | None): If not None or 0, will stream all rows to csv in batches of provided size
    """
    
    select  = _get_select(builder)
    columns = select._resolve_columns()
    
    with open(filename, 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(columns)
        
        if not stream_batch_size:
            repr_rows = select.fetch.all()
            writer.writerows(repr_rows)
            return
        
        for rows in select.fetch.itermany(stream_batch_size):
            writer.writerows(rows)


def to_dicts(builder : Convertible) -> list[dict[str, SqlValue]]:
    """ 
    Converts query or whole table to pandas friendly format

    Args:
        builder (BasicSelect | Where | BasicMixin): Table or select statement to convert to list of dicts

    Returns:
        out (list[dict[str, SqlValue]]): list of rows mappings
    
    Example:

    ```python
    import pandas as pd
    
    df = pd.DataFrame(to_dicts(table))
    ```
    """
    
    select  = _get_select(builder)
    
    columns = select._resolve_columns()
    rows = select.fetch.all()

    return [dict(zip(columns, row)) for row in rows]


def to_dicts_stream(
        builder : Convertible, 
        batch_size : int
    ) -> Generator[list[dict[str, SqlValue]], None, None]:
    """
    Converts query or whole table to pandas friendly format and yields it in batches

    Args:
        builder (BasicSelect | Where | BasicMixin): Table or select statement to convert to list of dicts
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
    
    select  = _get_select(builder)
    
    columns = select._resolve_columns()

    for rows in select.fetch.itermany(batch_size):
        yield [dict(zip(columns, row)) for row in rows]
