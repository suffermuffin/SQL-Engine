""" Translation module between python and sqlite3 types """
from collections.abc import Iterable
from sqlite3 import register_adapter, register_converter
from types import NoneType, UnionType
from typing import get_args, Callable
from datetime import datetime

from .custom import CustomType
from .utils import is_custom_type
from ._translate import register_boolean, register_datetime

from sqlengine.exceptions import SqlEngineError
from sqlengine._config import (
    SQL_BOOL,
    SQL_DATETIME,
    SQL_BYTES,
    SQL_FLOAT,
    SQL_INT,
    SQL_NOT_NULL,
    SQL_STR,
)

# https://docs.python.org/3/library/sqlite3.html#sqlite-and-python-types
_TYPES_MAP : dict[type, str] = {
    int     : SQL_INT,
    float   : SQL_FLOAT,
    str     : SQL_STR,
    bytes   : SQL_BYTES,
}

# Common types that would otherwise need CustomType implementation
_ADAPTERS_MAP : dict[type, str] = {
    bool : SQL_BOOL,
    datetime : SQL_DATETIME
}


_ADAPTER_REGISTERS : dict[type, Callable[[], None]] = {
    bool : register_boolean,
    datetime : register_datetime
}


def register_common_type(type_ : type):

    if type_ in _ADAPTER_REGISTERS:
        return _ADAPTER_REGISTERS[type_]()

    raise SqlEngineError(f"{type_} is not in common adapters")


def register_custom_type(cls : type[CustomType], type_name : str | None = None) -> None:
    """ 
    Register custom type into sqlite3 to be able to store it in tables
    
    Args:
        cls (CustomType): Class that implements `from_sql(cls, sql : bytes) -> Self` and `
            to_sql(self) -> int | float | str | bytes | None`
        type_name (str | None): Colname that would be linked to this type
    """

    type_name = type_name if type_name else cls.__name__.upper()
    register_adapter(cls, lambda x: x.to_sql())
    register_converter(type_name, cls.from_sql)


def _validate_union(union : UnionType, nullable : bool | None) -> bool:
    types = get_args(union)
    if len(types) != 2 or NoneType not in types:
        raise SqlEngineError(
            "Column annotation must be either a single type `T` "
            "or `UnionType` with `T` and `None` (i.e., `T | None`), "
            f"received: {union}"
        )

    if nullable is False:
        raise SqlEngineError(
            f"`Column({union})` is not supported, "
            "declare nullable columns as `Column(T, nullable=True)`"
        )

    return True


def _resolve_union(union : UnionType) -> type:
    
    types = get_args(union)
    resolved = None
    
    for t in types:
        if t is not NoneType:
            resolved = t
            break

    if resolved is None:
        raise SqlEngineError(f"Type was not resolved for union `{union}`")

    return resolved


def pytype_to_sqltype(
        type_ : type | type[CustomType] | UnionType,
        nullable : bool | None = None
    ) -> str:
    """ Converts python type to sql type for columns """
    
    if isinstance(type_, UnionType):
        nullable = _validate_union(type_, nullable)
        type_ = _resolve_union(type_)

    if type_ in _TYPES_MAP:
        sqltype = _TYPES_MAP[type_]

    elif type_ in _ADAPTERS_MAP:
        sqltype = _ADAPTERS_MAP[type_]

    elif is_custom_type(type_):
        sqltype = type_.__name__.upper()

    else:
        raise SqlEngineError(
            f"{type_} is not natively supported by sqlite3, use CustomType protocol"
        )

    return sqltype if nullable else f"{sqltype} {SQL_NOT_NULL}"


def check_register_types(
        types : Iterable[type | UnionType | type[CustomType]]
    ) -> bool:

    needs_detect = False

    for type_ in types:

        if isinstance(type_, UnionType):
            type_ = _resolve_union(type_)

        if is_custom_type(type_):
            register_custom_type(type_)
            needs_detect = True

        elif type_ in _ADAPTERS_MAP:
            register_common_type(type_)
            needs_detect = True

    return needs_detect


        
