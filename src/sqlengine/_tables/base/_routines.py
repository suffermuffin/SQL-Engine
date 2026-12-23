import warnings
from collections import Counter
from types import NoneType
from typing import TYPE_CHECKING, get_args, get_origin

from sqlengine._config import SQL_NOT_NULL
from sqlengine._types.adapters import pytype_to_sqltype
from sqlengine.exceptions import GenericArgsWarning, SqlEngineError, TableDeclarationError

if TYPE_CHECKING:
    from .table import BasicMixin


def _type_names(types : tuple) -> str:
    """ `(int, str | None)` -> `[int, str | None]` """
    return f"[{', '.join(getattr(t, '__name__', repr(t)) for t in types)}]"


def _column_annotations(cls : "type[BasicMixin]") -> str:
    """ Copyable generic arguments for the columns, e.g. `[int, str | None]` """
    pytypes, sqltypes = getattr(cls, "__pytypes__", ()), cls.__sqltypes__
    if len(pytypes) != len(sqltypes):
        return str(list(sqltypes))

    names = []
    for pytype, sqltype in zip(pytypes, sqltypes):
        # bare tables keep `T | None` in `__pytypes__`, typed tables keep `T`
        base = next((a for a in get_args(pytype) if a is not NoneType), pytype)
        name = getattr(base, "__name__", repr(base))
        names.append(name if SQL_NOT_NULL in sqltype.upper() else f"{name} | None")

    return f"[{', '.join(names)}]"


def validate_generic_args(cls : "type[BasicMixin]") -> None:
    """
    Warns with `GenericArgsWarning` if generic arguments of the table, e.g.
    `SqlTableMixinTyped[int, str | None]`, don't match the sql types of its columns.
    Only the class's own sqlengine base is checked, arguments that can't be converted
    to sql types (`TypeVar`, `Any`, ...) skip the check
    """
    args = next((
        get_args(base) for base in vars(cls).get("__orig_bases__", ())
        if getattr(get_origin(base), "__module__", "").startswith("sqlengine.")
    ), None)

    if not args:
        return

    try:
        expected = tuple(pytype_to_sqltype(arg) for arg in args)
    except SqlEngineError:
        return

    if expected != tuple(cls.__sqltypes__):
        warnings.warn(
            f"{cls.__tablename__}: generic arguments {_type_names(args)} don't match "
            f"columns, should be: {_column_annotations(cls)}. "
            "Generic arguments are only used for static typing, "
            "filter `GenericArgsWarning` to silence this warning",
            GenericArgsWarning,
            # validate -> __init_subclass__ -> ABCMeta.__new__ -> class statement
            stacklevel=4,  
        )


def validate_attributes(cls : "type[BasicMixin]") -> None:

    table_name = cls.__tablename__

    if table_name.lower() == "table":
        raise TableDeclarationError(
            f"{table_name}: Can't use 'table' as `__tablename__`. "
            "It's a restricted syntax word in sql."
        )

    n_types, n_cols = len(cls.__sqltypes__), len(cls.__colnames__)

    if n_cols < 1:
        raise TableDeclarationError(
            f"{table_name}: Can't declare table without any columns"
        )

    if not n_types == n_cols:
        raise TableDeclarationError(
            f"{table_name}: `__sqltypes__` and `__colnames__` length mismatch: "
            f"types={n_types}, columns={n_cols}")
    
    wrong_primaries = [
        prim for prim in cls.__primary__ if
        prim not in cls.__colnames__
    ]

    if wrong_primaries:
        raise TableDeclarationError(
            f"{table_name}: Keys {wrong_primaries} can't be "
            "primaries as they are not declared in `__colnames__`"
        )

    duplicates = [
        k for k, v in Counter(cls.__colnames__).items() if v > 1
    ]

    if duplicates:
        raise TableDeclarationError(
            f"Columns {duplicates} have duplicates in declarations"
        )

