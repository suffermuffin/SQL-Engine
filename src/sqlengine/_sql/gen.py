from typing import Sequence, Iterable

from sqlengine.exceptions import SqlEngineError


def quote(name : str) -> str:
    """ Quotes SQL identifier (table or column name), doubling inner double quotes """
    return '"' + name.replace('"', '""') + '"'


def resolve_columns(names : Iterable[str], known : Sequence[str]) -> list[str]:
    """
    Checks that every name in `names` is a column from `known` and returns them
    spelled as declared. Matching is case-insensitive, same as in SQLite.

    This check is required for quoted names: SQLite treats a double-quoted name
    that matches no column as a string literal, so a typo would silently become
    an always-true or always-false condition instead of an error.
    """
    canonical = {col.lower() : col for col in known}
    resolved  : list[str] = []
    unknown   : list[str] = []

    for name in names:
        col = canonical.get(name.lower())
        if col is None:
            unknown.append(name)
        else:
            resolved.append(col)

    if unknown:
        raise SqlEngineError(f"Unknown column(s) {unknown}. Available columns: {list(known)}")

    return resolved


def format_list(items : Sequence | set, brackets : bool = True) -> str:
    """ Formats list into `(item1, item2, ...)` format """
    items_str = ', '.join([str(i) for i in items])
    return f'({items_str})' if brackets else items_str


def create_table(
        tablename: str,
        columns  : Sequence[str],
        types    : Sequence[str],
        primary  : Sequence[str]
    ) -> str:

    columns_types = format_list([
        f'{col} {dtype}' for col, dtype 
        in zip(columns, types)], brackets=False)

    
    primary_keys = f", PRIMARY KEY {format_list(primary)}" if primary else ""
    
    return (
        f"CREATE TABLE IF NOT EXISTS {tablename} "
        f"({columns_types}{primary_keys});"
    )


def drop_table(tablename : str) -> str:
    return f"DROP TABLE IF EXISTS {tablename}"


def values_placeholder(n_values : int) -> str:
    """ Creates placeholder `(?, ?, ?, ...)` with "?" `n_values` times """
    return format_list(['?']*n_values)


def bulk_placeholder(n_values : int, n_rows : int) -> str:
    """ Creates placeholders `(?, ?, ..), (?, ?, ..), ...` for each row """
    place_holder = values_placeholder(n_values)
    return format_list([place_holder]*n_rows, False)


def insert(tablename : str, columns : Sequence[str], values : str) -> str:
    """ Creates insert query """
    return f"INSERT INTO {tablename} {format_list(columns)} VALUES {values};"


def insert_row(tablename : str, columns : Sequence[str]) -> str:
    """ Creates insert query for 1 row """
    n_values = len(columns)
    placeholder = values_placeholder(n_values)
    return insert(tablename, columns, placeholder)


def insert_many(tablename : str, columns : list[str], n_rows : int) -> str:
    """ Creates insert query for multiple rows """
    n_values = len(columns)
    placeholder = bulk_placeholder(n_values, n_rows)
    return insert(tablename, columns, placeholder)


def delete_rows(tablename : str, where_clause : str) -> str:
    return f"DELETE FROM {tablename} WHERE {where_clause};"


def select(
      tablename   : str,
      columns     : str | list[str]  = "*",
      where_clause: str | None       = None,
      group_by    : str | None       = None,
      order_by    : str | None       = None,
      limit       : int | str | None = None
    ) -> str: 
    """ Creates select query """
    
    _columns = columns if isinstance(columns, str) else format_list(columns, False)
    
    query  = f"SELECT {_columns} FROM {tablename}"
    query += f" WHERE {where_clause}" if where_clause else ""
    query += f" GROUP BY {group_by}"  if group_by     else ""
    query += f" ORDER BY {order_by}"  if order_by     else ""
    query += f" LIMIT {limit}"        if limit        else ""
    query += ";"

    return query


def table_exists(tablename : str = "?"):
    query = (
        "SELECT 1 FROM sqlite_master "
        f"WHERE type = 'table' AND name = {tablename} "
        "COLLATE NOCASE LIMIT 1"
    )
    return query


def upsert(tablename : str, columns : Sequence[str], primary_key : Sequence[str]) -> str:
    """
    Creates query to upsert (update or insert) row based on `primary_key`

    Args:
        tablename (str): name of the table in db
        columns (list[str]): list of table columns
        primary_key (list[str]): list of primary keys
    """
    placeholder  = values_placeholder(len(columns))
    non_primary  = set(columns) - set(primary_key)
    updated_list = [f"{col}=excluded.{col}" for col in non_primary]
    
    columns_str = format_list(columns)
    updated_str = format_list(updated_list, False)
    primary_str = format_list(primary_key)

    query = (
        f"INSERT INTO {tablename} {columns_str} VALUES {placeholder} "
        f"ON CONFLICT {primary_str} "
        f"DO UPDATE SET {updated_str};"
    )
    return query
