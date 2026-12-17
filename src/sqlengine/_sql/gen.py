from collections.abc import Iterable, Sequence
from typing import Literal

from sqlengine._types.utils import assert_str_seq
from sqlengine.exceptions import SqlEngineError


type OnConflict = Literal["error", "ignore", "update"]



def quote(name : str) -> str:
    """ Quotes SQL identifier (table or column name), doubling inner double quotes """
    return '"' + name.replace('"', '""') + '"'


def resolve_columns(names : Iterable, known : Sequence[str]) -> list[str]:
    """
    Checks that every name in `names` is a column from `known` and returns them
    spelled as declared. Matching is case-insensitive, same as in SQLite.

    This check is required for quoted names: SQLite treats a double-quoted name
    that matches no column as a string literal, so a typo would silently become
    an always-true or always-false condition instead of an error.
    """
    assert_str_seq(known)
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


def format_list(items : Sequence, brackets : bool = True) -> str:
    """ Formats list into `(item1, item2, ...)` format """
    items_str = ', '.join([str(i) for i in items])
    return f'({items_str})' if brackets else items_str


def create_table(
        tablename: str,
        columns  : Sequence[str],
        types    : Sequence[str],
        primary  : Sequence[str]
    ) -> str:

    assert_str_seq(columns, types, primary)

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


def delete_rows(tablename : str, where_clause : str) -> str:
    return f"DELETE FROM {tablename} WHERE {where_clause};"


def update_rows(tablename : str, setters : Sequence[str], where_clause : str = "") -> str:
    """ Creates update query, where `setters` are expressions like `column = ?` """
    assert_str_seq(setters)
    where = f" WHERE {where_clause}" if where_clause else ""
    return f"UPDATE {tablename} SET {format_list(setters, brackets=False)}{where};"


def table_exists(tablename : str = "?"):
    query = (
        "SELECT 1 FROM sqlite_master "
        f"WHERE type = 'table' AND name = {tablename} "
        "COLLATE NOCASE LIMIT 1"
    )
    return query


def insert(
        tablename: str,
        columns: Sequence[str],
        *,
        on_conflict: OnConflict = "error",
        target: Sequence[str] = (),
        update: Sequence[str] | None = None,
    ) -> str:
    """
    Creates a query to insert one row, optionally resolving conflicts

    Args:
        tablename: name of the table
        columns: columns receiving values, in placeholder order
        on_conflict: "error" (plain insert), "ignore" (DO NOTHING) or "update" (DO UPDATE)
        target: columns of the conflicting key; usually the primary key
        update: columns to overwrite on conflict; defaults to every inserted column outside `target`
    """
    assert_str_seq(columns, target)

    query = f"INSERT INTO {tablename} {format_list(columns)} VALUES {values_placeholder(len(columns))}"
    if on_conflict == "error":
        return query

    conflict = f"ON CONFLICT {format_list(target)}" if target else "ON CONFLICT"

    if update is None:
        update = [c for c in columns if c not in target]

    if on_conflict == "ignore" or not update:
        return f"{query} {conflict} DO NOTHING"

    if missing := [c for c in update if c not in columns]:
        raise ValueError(f"Can't update {missing} on conflict: no values were given for them")

    sets = format_list([f"{c} = excluded.{c}" for c in update], brackets=False)
    return f"{query} {conflict} DO UPDATE SET {sets}"
