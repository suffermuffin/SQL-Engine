from sqlengine import sqlgen as sql
from sqlengine._tables.bare.table import BasicMixin
from sqlengine.typed import SqlTableMixinTyped
from sqlengine.schema import Schema

import re

RE_COLTYPE = re.compile(r'([a-zA-Z]*)(?=\D)?')

# TODO: populate
SQL_PY_TYPES = {
    "NVARCHAR" : "str",
    "NUMERIC"  : "float",
    "REAL"     : "float",
    "INTEGER"  : "int",
    "TEXT"     : "int",
    "BLOB"     : "bytes"
}

TEMPLATE_IMPORT = "from sqlengine.typed import SqlTableMixinTyped, Column\n\n\n"
TEMPLATE_CLASS  = "class {tablename}(SqlTableMixinTyped[{pytypes}]):\n"
TAB = " " * 4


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
# TODO: make `https://github.com/mizanur-rahman/sqlite-datasets/blob/main/data/meal.db` work
# TODO: detect not null constraints in schema.py
# TODO: quote tablenames and columns
# TODO: add datetime to common types
# TODO: Add more sql syntax lingo to _config.py
# TODO: docstrings

# This module
# TODO: resolve spaces for attr names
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
    reserved_attrs = set((*SqlTableMixinTyped.__dict__.keys(), *BasicMixin.__dict__.keys()))

    primary = schema['primary']

    src_cols, src_types = schema['columns'], schema['sqltypes']

    for col, tp in zip(src_cols, src_types):
        other_name = None
        if col in reserved_attrs:
            col = col + "_"
            other_name = col
        re_type, nullable = get_type(tp)
        py_type = SQL_PY_TYPES.get(re_type, f"\"{re_type}\"")
        is_primary = col in primary
        columns.append((col, py_type, is_primary, nullable, other_name))
        annotation.append(py_type + " | None" if nullable else "")

    canvas = TEMPLATE_IMPORT
    canvas += TEMPLATE_CLASS.format(
        tablename=schema['tablename'], 
        pytypes=sql.format_list(annotation, brackets=False)
    )
    for col in columns:
        canvas += resolve_column(*col)

    return canvas