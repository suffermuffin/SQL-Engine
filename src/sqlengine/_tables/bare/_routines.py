import inspect

from typing import get_origin, get_args
from typing import TYPE_CHECKING

from sqlengine.exceptions import TableDeclarationError

from sqlengine._types.adapters import pytype_to_sqltype
from .primary import Primary

if TYPE_CHECKING:
    from .table import SqlTableMixinBare


def get_dunders(cls : "type[SqlTableMixinBare]"):

    annotations = inspect.get_annotations(cls)
    namespace = vars(cls)

    tablename = namespace.get("__tablename__") or cls.__name__

    colnames = list(getattr(cls, "__colnames__", []))
    sqltypes = list(getattr(cls, "__sqltypes__", []))
    primary  = list(getattr(cls, "__primary__",  []))
    
    decl_types = []

    for name, type_ in annotations.items():
        if name.startswith("_"):
            continue
        
        if name in colnames:
            raise TableDeclarationError(
                f"Annotated column `{name}` is already in __colnames__"
            )
        
        colnames.append(name)
        
        if not get_origin(type_) == Primary:
            sqltypes.append(pytype_to_sqltype(type_))
            decl_types.append(type_)
            continue

        if name in primary:
            raise TableDeclarationError(
                f"Annotated primary column `{name}` is already in __primary__"
            )
        
        primary_type = get_args(type_)[0]

        if not primary_type:
            raise TableDeclarationError(
                "Primary type was declared without the type. "
                "Usage: `my_column : Primary[T]`, where T is desired type"
            )

        sqltypes.append(pytype_to_sqltype(primary_type))
        decl_types.append(primary_type)
        primary.append(name)

    return (
        tablename,
        tuple(colnames),
        tuple(primary),
        tuple(sqltypes),
        tuple(decl_types),
    )


def validate_attributes(cls : "type[SqlTableMixinBare]") -> None:

    if cls.__tablename__.lower() == "table":
        raise TableDeclarationError(
            "Can't use 'table' as `__tablename__`. It's a restricted syntax word in sql."
        )

    n_types, n_cols = len(cls.__sqltypes__), len(cls.__colnames__)

    if not n_types == n_cols:
        raise TableDeclarationError((f'`__sqltypes__` and `__colnames__`: length mismatch: types = {n_types}, columns = {n_cols}'))
    
    wrong_primaries = [
        prim for prim in cls.__primary__ if
        prim not in cls.__colnames__
    ]

    if wrong_primaries:
        raise TableDeclarationError(f'`__primary__`: Keys {wrong_primaries} can\'t be primaries as they are not declared in __colnames__')

