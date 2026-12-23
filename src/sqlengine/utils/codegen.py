import os
import re
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Mapping, NamedTuple

from sqlengine import sqlgen as sql
from sqlengine._tables.bare.table import BasicMixin
from sqlengine.typed import SqlTableMixinTyped
from sqlengine.schema import Schema


__all__ = ["render_typed_table", "write_typed_table", "insert_typed_table"]


_RE_COLTYPE         = re.compile(r'([a-zA-Z]*)(?=\D)?')
_RE_COLNAME_BARE    = re.compile(r'[^a-zA-Z0-9]')
_RE_DIGITS_AT_START = re.compile(r'^\d+')
_RE_MANY_UNDERS     = re.compile(r'\_{2,}')
_RE_SNAKE_1         = re.compile(r'([A-Z]+)([A-Z][a-z])')
_RE_SNAKE_2         = re.compile(r'([a-z\d])([A-Z])')

_TAB                = " " * 4
_TEMPLATE_IMPORT    = "from sqlengine.typed import SqlTableMixinTyped, Column\n"
_TEMPLATE_IMPORT_PY = "from {module} import {name}\n"
_NO_IMPORT_MODULES  = {"builtins", "__main__"}
_TEMPLATE_CLASS     = "class {tablename}(SqlTableMixinTyped[{pytypes}]):\n\n"
_TEMPLATE_TABLENAME = "{tab}__tablename__ = \"{tablename}\"\n\n"

_RESERVED_ATTRS = set((*SqlTableMixinTyped.__dict__.keys(), *BasicMixin.__dict__.keys()))


class _ColumnSpec(NamedTuple):
    attr     : str
    pytype   : str
    primary  : bool
    nullable : bool
    name     : str | None  # original column name, if it differs from `attr`


_SQL_PY_TYPES : dict[str, type] = {
    "INT"     : int,
    "CHAR"    : str,
    "CLOB"    : str,
    "TEXT"    : str,
    "BLOB"    : bytes,
    "REAL"    : float,
    "FLOA"    : float,
    "DOUB"    : float,
    "NUMERIC" : float,
    "NULL"    : bytes,
    "DATETIME": datetime,
}


def _get_annotation_type(re_type : str, type_map : Mapping[str, type | str]) -> type | str:
    """
    First user defined mapping, then check in sqlite3-like order,
    fallback to quoted str of resolved sql type
    """
    if re_type in type_map:
        return type_map[re_type]

    for sql_type, py_type in _SQL_PY_TYPES.items():
        if sql_type in re_type:
            return py_type

    return "\"" + re_type + "\""


def _get_import(type_ : type | str) -> str | None:
    """ Import line for a non-builtin type, `None` for builtins and str annotations """
    if isinstance(type_, str) or type_.__module__ in _NO_IMPORT_MODULES:
        return None

    return _TEMPLATE_IMPORT_PY.format(module=type_.__module__, name=type_.__name__)


def _format_column_name(column : str, snake_case : bool) -> tuple[str, str | None]:
    """ Valid attribute name for `column`, plus the original name if it differs (case ignored) """
    other_name = None
    _column = re.sub(_RE_DIGITS_AT_START, "", column)
    _column = re.sub(_RE_COLNAME_BARE, "_", _column)

    if snake_case:
        _column = re.sub(_RE_SNAKE_1, r"\1_\2", _column)
        _column = re.sub(_RE_SNAKE_2, r"\1_\2", _column)
        _column = _column.lower()

    _column = re.sub(_RE_MANY_UNDERS, "_", _column)
    _column = _column.strip("_")

    if _column in _RESERVED_ATTRS:
        _column += "_"

    if _column.lower() != column.lower():
        other_name = column

    return _column, other_name


def _format_tablename(tablename : str) -> tuple[str, str | None]:
    """
    PascalCase class name for `tablename`, 
    plus the original name if it differs (case ignored) 
    """
    other      = None
    _tablename = "".join(s[:1].upper() + s[1:] for s in tablename.split("_"))

    if _tablename.lower() != tablename.lower():
        other = tablename

    return _tablename, other


def _render_column(column : _ColumnSpec, tab : str = _TAB) -> str:
    internals = [column.pytype]
    if column.primary:
        internals.append("primary=True")
    if column.nullable:
        internals.append("nullable=True")
    if column.name is not None:
        internals.append(f"name=\"{column.name}\"")

    return f"{tab}{column.attr} = Column" + sql.format_list(internals) + "\n"


def _parse_sql_type(sql_type : str) -> tuple[str, bool]:
    """ Leading type word of a declared SQL type and whether the column is nullable """
    rt = re.match(_RE_COLTYPE, sql_type)
    if rt is None:
        raise ValueError(sql_type)

    re_type  = rt.group(0)
    nullable = "NOT NULL" not in sql_type
    return re_type, nullable


def render_typed_table(
        schema : Schema,
        type_map : Mapping[str, type | str] = {},
        tab : str = _TAB,
        column_snake_case : bool = False
    ) -> str:
    """
    Render source code of a `SqlTableMixinTyped` class for the table described by `schema`

    The table name becomes a PascalCase class name and column names become valid
    attributes. Original names that differ are kept via `__tablename__` and
    `Column(name=...)`. Columns without `NOT NULL` are rendered as nullable.
    Imports for non-builtin column types (e.g. `datetime`) are added at the top.

    Args:
        schema (Schema): Schema of the table, e.g. from `get_table_schema`
        type_map (Mapping[str, type | str]): Overrides for SQL type to Python type,
            checked before the defaults. Keys are the leading letters of the
            declared SQL type (`"DECIMAL"` for `DECIMAL(10,2)`). A `type` value is
            imported in the generated code, a `str` value is written as-is.
            Types not found anywhere are written as a quoted SQL type name
        tab (str): Indentation of the class body
        column_snake_case (bool): Convert column attribute names to snake_case

    Returns:
        code (str): Python source of the module with imports and the class

    Example:
        ```python
        schema = get_table_schema("chinook.db", "Album")
        print(render_typed_table(schema))
        # from sqlengine.typed import SqlTableMixinTyped, Column
        #
        #
        # class Album(SqlTableMixinTyped[int, str, int]):
        #
        #     AlbumId = Column(int, primary=True)
        #     Title = Column(str)
        #     ArtistId = Column(int)
        ```
    """
    columns    : list[_ColumnSpec] = []
    annotation : list[str] = []
    imports    = {_TEMPLATE_IMPORT}

    primary = set(p.lower() for p in schema['primary'])
    tn, other_tn = _format_tablename(schema["tablename"])

    for col, tp in zip(schema['columns'], schema['sqltypes']):

        attr, other_name  = _format_column_name(col, column_snake_case)
        re_type, nullable = _parse_sql_type(tp)
        type_             = _get_annotation_type(re_type, type_map)
        py_type           = type_ if isinstance(type_, str) else type_.__name__

        if (import_line := _get_import(type_)) is not None:
            imports.add(import_line)

        columns.append(_ColumnSpec(
            attr=attr,
            pytype=py_type,
            primary=col.lower() in primary,
            nullable=nullable,
            name=other_name,
        ))
        annotation.append(py_type + " | None" if nullable else py_type)

    canvas = "".join(sorted(imports)) + "\n\n"
    canvas += _TEMPLATE_CLASS.format(
        tablename=tn,
        pytypes=sql.format_list(annotation, brackets=False)
    )

    if other_tn:
        canvas += _TEMPLATE_TABLENAME.format(tab=tab, tablename=other_tn)

    for column in columns:
        canvas += _render_column(column, tab=tab)

    return canvas


def _resolve_target(filename : str | os.PathLike[str] | ModuleType) -> Path:
    """ Turns a path-like or a module (via its `__file__`) into a `Path` """
    if isinstance(filename, ModuleType):
        file = getattr(filename, "__file__", None)
        if file is None:
            raise ValueError(
                f"Module {filename.__name__!r} has no `__file__` "
                "(built-in or namespace module)"
            )
        return Path(file)

    return Path(filename)


def write_typed_table(
        schema : Schema,
        filename : str | os.PathLike[str] | ModuleType,
        *,
        overwrite : bool = False,
        type_map : Mapping[str, type | str] = {},
        tab : str = _TAB,
        column_snake_case : bool = False
    ) -> Path:
    """
    Render typed table class from `schema` and write it to `filename`

    Args:
        schema (Schema): Schema of the table to render
        filename (str | PathLike | ModuleType): Target file. A module is resolved
            to its `__file__`, so with `overwrite=True` its code gets replaced
        overwrite (bool): Replace the file if it exists, otherwise raise `FileExistsError`
        type_map, tab, column_snake_case: Passed to `render_typed_table`

    Returns:
        path (Path): Path of the written file

    Raises:
        FileExistsError: File exists and `overwrite` is `False`
        FileNotFoundError: Parent directory doesn't exist (it is not created)
    """
    code = render_typed_table(schema, type_map, tab, column_snake_case)
    path = _resolve_target(filename)

    parent = path.parent
    if not parent.is_dir():
        raise FileNotFoundError(f"Directory {str(parent)!r} does not exist")

    with open(path, "w" if overwrite else "x", encoding="utf-8") as f:
        f.write(code)

    return path


def insert_typed_table(
        schema : Schema,
        *,
        replace : bool = False,
        type_map : Mapping[str, type | str] = {},
        tab : str = _TAB,
        column_snake_case : bool = False
    ) -> None:
    """
    Render typed table class from `schema` and put it into the next IPython cell

    Works in Jupyter Notebook, JupyterLab and the IPython terminal, other
    frontends (e.g. Colab) may silently ignore it. Only the last call per
    executed cell takes effect, so join several tables into one call yourself.

    Args:
        schema (Schema): Schema of the table to render
        replace (bool): Replace the current cell instead of creating a new one
        type_map, tab, column_snake_case: Passed to `render_typed_table`

    Raises:
        RuntimeError: IPython is not installed or not running
    """
    try:
        from IPython import get_ipython  # pyright: ignore[reportMissingImports]
    except ImportError:
        raise RuntimeError("IPython is not installed") from None

    ip = get_ipython()
    if ip is None:
        raise RuntimeError("Not running inside an IPython kernel")

    code = render_typed_table(schema, type_map, tab, column_snake_case)
    ip.set_next_input(code, replace=replace)