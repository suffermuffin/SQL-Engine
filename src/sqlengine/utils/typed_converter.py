import re
from typing import Mapping

from sqlengine import sqlgen as sql
from sqlengine._tables.bare.table import BasicMixin
from sqlengine.typed import SqlTableMixinTyped
from sqlengine.schema import Schema


RE_COLTYPE         = re.compile(r'([a-zA-Z]*)(?=\D)?')
RE_COLNAME_BARE    = re.compile(r'[^a-zA-Z0-9]')
RE_DIGITS_AT_START = re.compile(r'^\d+')
RE_MANY_UNDERS     = re.compile(r'\_{2,}')
RE_SNAKE_1         = re.compile(r'([A-Z]+)([A-Z][a-z])')
RE_SNAKE_2         = re.compile(r'([a-z\d])([A-Z])')

TAB                = " " * 4
TEMPLATE_IMPORT    = "from sqlengine.typed import SqlTableMixinTyped, Column\n\n\n"
TEMPLATE_CLASS     = "class {tablename}(SqlTableMixinTyped[{pytypes}]):\n\n"
TEMPLATE_TABLENAME = "{tab}__tablename__ = \"{tablename}\"\n\n"

RESERVED_ATTRS = set((*SqlTableMixinTyped.__dict__.keys(), *BasicMixin.__dict__.keys()))


SQL_PY_TYPES = {
    "INT"     : "int",
    "CHAR"    : "str",
    "CLOB"    : "str",
    "TEXT"    : "str",
    "BLOB"    : "bytes",
    "REAL"    : "float",
    "FLOA"    : "float",
    "DOUB"    : "float",
    "NUMERIC" : "float",
    "NULL"    : "bytes",
    "DATETIME": "datetime",
}


def get_annotation_type(re_type : str, type_map : Mapping[str, type | str]) -> str:
    """ 
    First user defined mapping, then check in sqlite3-like order, 
    fallback to quoted str of resolved sql type
    """
    if re_type in type_map:
        type_ = type_map[re_type]
        return type_ if isinstance(type_, str) else type_.__name__

    for sql, py_type in SQL_PY_TYPES.items():
        if sql in re_type:
            return py_type

    return "\"" + re_type + "\""


def format_column_name(column : str, snake_case : bool) -> tuple[str, str | None]:
    other_name = None
    _column = re.sub(RE_DIGITS_AT_START, "", column)
    _column = re.sub(RE_COLNAME_BARE, "_", _column)

    if snake_case:
        _column = re.sub(RE_SNAKE_1, r"\1_\2", _column)
        _column = re.sub(RE_SNAKE_2, r"\1_\2", _column)
        _column = _column.lower()

    _column = re.sub(RE_MANY_UNDERS, "_", _column)
    _column = _column.strip("_")

    if _column in RESERVED_ATTRS:
        _column += "_"

    if _column.lower() != column.lower():
        other_name = column

    return _column, other_name


def resolve_tablename(tablename : str) -> tuple[str, str | None]:
    other      = None
    _tablename = ""

    names = tablename.split("_")

    for s in names:
        _tablename += s.title()

    if _tablename != tablename:
        other = tablename

    return _tablename, other
    

def resolve_column(
        colname   : str,
        pytype    : str,
        primary   : bool,
        nullable  : bool,
        other_name: str | None = None,
        tab = TAB
    ) -> str:

    canvas = f"{tab}{colname} = Column"
    internals = []
    internals.append(pytype)
    if primary:
        internals.append("primary=True")
    if nullable:
        internals.append("nullable=True")
    if other_name is not None:
        internals.append(f"name=\"{other_name}\"")

    inner = sql.format_list(internals)

    return canvas + inner + "\n"


def get_type(sql_type : str):
    rt = re.match(RE_COLTYPE, sql_type)
    if rt is None:
        raise ValueError(sql_type)

    re_type  = rt.group(0)
    nullable = "NOT NULL" not in sql_type
    return re_type, nullable

# Overal
# DONE: make `https://github.com/mizanur-rahman/sqlite-datasets/blob/main/data/meal.db` work
# DONE: detect not null constraints in schema.py
# DONE: quote tablenames and columns
# TODO: add datetime to common types
# TODO: Add more sql syntax lingo to _config.py
# TODO: docstrings

# This module
# DONE: resolve spaces for attr names
# DONE: add types lookup as optional arguments
# DONE: + Custom/Any types as values
# DONE: Optional `TAB` length or str
# TODO: add to file writing
# TODO: ipkeranl cell inserts?
# TODO: factor it all nicely
def schema_to_typed(
        schema : Schema,
        type_map : Mapping[str, type | str] = {},
        tab : str = TAB,
        column_snake_case : bool = False
    ): 
    #             colname pytype primary nullable othername
    columns : list[tuple[str, str, bool, bool, str|None]] = []
    annotation = []

    primary = set(p.lower() for p in schema['primary'])

    src_cols, src_types = schema['columns'], schema['sqltypes']
    tn, other_tn = resolve_tablename(schema["tablename"])

    for col, tp in zip(src_cols, src_types):

        col, other_name   = format_column_name(col, column_snake_case)
        re_type, nullable = get_type(tp)
        py_type           = get_annotation_type(re_type, type_map)
        
        is_primary = (col.lower() in primary) \
            if other_name is None \
            else (other_name.lower() in primary)

        columns.append((col, py_type, is_primary, nullable, other_name))
        annotation.append(py_type + " | None" if nullable else py_type)

    canvas = TEMPLATE_IMPORT
    canvas += TEMPLATE_CLASS.format(
        tablename=tn, 
        pytypes=sql.format_list(annotation, brackets=False)
    )

    if other_tn:
        canvas += TEMPLATE_TABLENAME.format(tab=tab, tablename=other_tn)

    for col in columns:
        canvas += resolve_column(*col, tab=tab)

    return canvas