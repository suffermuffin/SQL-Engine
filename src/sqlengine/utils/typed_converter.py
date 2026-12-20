import re

from sqlengine import sqlgen as sql
from sqlengine._tables.bare.table import BasicMixin
from sqlengine.typed import SqlTableMixinTyped
from sqlengine.schema import Schema


RE_COLTYPE = re.compile(r'([a-zA-Z]*)(?=\D)?')
RE_COLNAME_BARE = re.compile(r'[^a-zA-Z0-9]')
RE_DIGITS_AT_START = re.compile(r'^\d+')
RE_MANY_UNDERS = re.compile(r'\_{2,}')

TAB = " " * 4
TEMPLATE_IMPORT = "from sqlengine.typed import SqlTableMixinTyped, Column\n\n\n"
TEMPLATE_CLASS  = "class {tablename}(SqlTableMixinTyped[{pytypes}]):\n\n"
TEMPLATE_TABLENAME = TAB + "__tablename__ = \"{tablename}\"\n\n"

RESERVED_ATTRS = set((*SqlTableMixinTyped.__dict__.keys(), *BasicMixin.__dict__.keys()))

# TODO: populate
SQL_PY_TYPES = {
    "NVARCHAR" : "str",
    "NUMERIC"  : "float",
    "REAL"     : "float",
    "INTEGER"  : "int",
    "TEXT"     : "str",
    "BLOB"     : "bytes"
}


def format_column_name(column : str) -> tuple[str, str | None]:
    other_name = None
    _column = re.sub(RE_DIGITS_AT_START, "", column)
    _column = re.sub(RE_COLNAME_BARE, "_", _column)
    _column = re.sub(RE_MANY_UNDERS, "_", _column)
    _column = _column.strip("_")

    if _column in RESERVED_ATTRS:
        _column += "_"

    if _column != column:
        other_name = column

    return _column, other_name


def get_annotation_type(re_type : str):
    if re_type in SQL_PY_TYPES:
        return SQL_PY_TYPES[re_type]
    return "\"" + re_type + "\""


def resolve_tablename(tablename : str) -> tuple[str, str | None]:
    other = None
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
        other_name: str | None = None
    ) -> str:

    canvas = f"{TAB}{colname} = Column"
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
# TODO: add types lookup as optional arguments
# TODO: + Custom/Any types as values
# TODO: Optional `TAB` length or str
# TODO: add to file writing
# TODO: ipkeranl cell inserts?
# TODO: factor it all nicely
def schema_to_typed(schema : Schema): 
    #           colname  pytype primary nullable, othername
    columns : list[tuple[str, str, bool, bool, str|None]] = []
    annotation = []

    primary = schema['primary']

    src_cols, src_types = schema['columns'], schema['sqltypes']
    tn, other_tn = resolve_tablename(schema["tablename"])

    for col, tp in zip(src_cols, src_types):
        col, other_name = format_column_name(col)
        re_type, nullable = get_type(tp)
        py_type = get_annotation_type(re_type)
        is_primary = col in primary
        columns.append((col, py_type, is_primary, nullable, other_name))
        annotation.append(py_type + " | None" if nullable else py_type)

    canvas = TEMPLATE_IMPORT
    canvas += TEMPLATE_CLASS.format(
        tablename=tn, 
        pytypes=sql.format_list(annotation, brackets=False)
    )

    if other_tn:
        canvas += TEMPLATE_TABLENAME.format(tablename=other_tn)

    for col in columns:
        canvas += resolve_column(*col)

    return canvas