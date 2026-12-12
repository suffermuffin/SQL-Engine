import sqlite3
from typing import Protocol, Self, TypeGuard, TypedDict, Any
from types import UnionType

from sqlengine._core.adapters import BOOL_SQL, REGISTRY_MAP

class CustomType(Protocol):
    @classmethod
    def from_sql(cls, sql : bytes) -> Self: 
        """ Method that accepts bytes and returns object instance """
        ...
    def to_sql(self) -> int | float | str | bytes | None: 
        """ Method that converts object instance to native sqlite3 value """
        ...


type SqlValue   = str | int | float | bytes | None | CustomType
type SqlRow     = tuple[SqlValue, ...]
type SqlType    = type[str | int | float | bytes | bool | CustomType]
type FetchRow   = tuple[Any, ...]





class Primary[T]:
    __slots__ = ()


# https://docs.python.org/3/library/sqlite3.html#sqlite-and-python-types
_TYPES_MAP : dict[type | UnionType, str] = {
    int     : "INTEGER NOT NULL",
    float   : "REAL NOT NULL",
    str     : "TEXT NOT NULL",
    bytes   : "BLOB NOT NULL",
    None | int   : "INTEGER",
    None | float : "REAL",
    None | str   : "TEXT",
    None | bytes : "BLOB",
}

# Common types that would otherwise need CustomType implementation
_ADAPTERS_MAP : dict[type | UnionType, str] = {
    bool : BOOL_SQL + " NOT NULL",
    None | bool : BOOL_SQL
}


def is_custom_type(type_: type | UnionType) -> TypeGuard[type[CustomType]]:
    return (
        type_ not in (str, int, float, bytes, bool)
        and isinstance(type_, type)
        and hasattr(type_, "from_sql")
        and hasattr(type_, "to_sql")
    )


def register_type(cls : type[CustomType], type_name : str | None = None) -> None:
    """ 
    Register custom type into sqlite3 to be able to store it in tables
    
    Args:
        cls (CustomType): Class that implements `from_sql(cls, sql : bytes) -> Self` and `
            to_sql(self) -> int | float | str | bytes | None`
        type_name (str | None): Colname that would be linked to this type
    """

    type_name = type_name if type_name else cls.__name__
    sqlite3.register_adapter(cls, lambda x: x.to_sql())
    sqlite3.register_converter(type_name, cls.from_sql)


def pytype_to_sqltype(type_ : type | UnionType) -> str:
    """ Converts python type to sql type """
    if type_ in _TYPES_MAP:
        return _TYPES_MAP[type_]

    if type_ in _ADAPTERS_MAP:
        return _ADAPTERS_MAP[type_]

    raise TypeError(f"{type_} is not natively supported by sqlite3, use CustomType protocol")
