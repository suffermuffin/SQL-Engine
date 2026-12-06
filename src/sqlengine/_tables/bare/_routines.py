import inspect

from typing import get_origin, get_args
from typing import Iterable
from typing import TYPE_CHECKING

from sqlengine.exceptions import TableDeclarationError
from sqlengine._common.types import Primary
from sqlengine._common.types import REGISTRY_MAP
from sqlengine._common.types import (
    is_custom_type, register_type, pytype_to_sqltype
)

if TYPE_CHECKING:
    from .table import SqlTableMixinBare


def _pytype_wrap(type_ : type) -> str:

    if is_custom_type(type_):
        return type_.__name__.upper()

    return pytype_to_sqltype(type_) 


def get_dunders(cls : "type[SqlTableMixinBare]"):

    annotations = inspect.get_annotations(cls)
    namespace = vars(cls)

    tablename = namespace.get("__tablename__") or cls.__name__

    colnames = list(getattr(cls, "__colnames__", []))
    sqltypes = list(getattr(cls, "__sqltypes__", []))
    primary  = list(getattr(cls, "__primary__",  []))
    
    decl_types = []

    for name, type_ in annotations.items():
        if name.startswith("_") or name.endswith("_"):
            continue
        
        if name in colnames:
            raise TableDeclarationError(f"Annotated column `{name}` is already in __colnames__")
        
        colnames.append(name)
        
        if not get_origin(type_) == Primary:
            sqltypes.append(_pytype_wrap(type_))
            decl_types.append(type_)
            continue

        if name in primary:
            raise TableDeclarationError(f"Annotated primary column `{name}` is already in __primary__")
        
        primary_type = get_args(type_)[0]

        if not primary_type:
            raise TableDeclarationError(("Primary type was declared without the type. "
            "Usage: `my_column : Primary[T]`, where T is desired type"))
        

        sqltypes.append(_pytype_wrap(primary_type))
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


def register_types(declared_types : Iterable[type]):
    
    needs_detect = False

    for _type in declared_types:

        if is_custom_type(_type):
            register_type(_type)
            needs_detect = True

        elif _type in REGISTRY_MAP:
            REGISTRY_MAP[_type]()
            needs_detect = True

    return needs_detect
