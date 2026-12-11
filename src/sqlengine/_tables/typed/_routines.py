from typing import TYPE_CHECKING, Sequence

from sqlengine._common.types import register_type, is_custom_type, REGISTRY_MAP
from sqlengine._common.connection import ConnectionManager

from .column import Column

if TYPE_CHECKING:
    from .table import SqlTableMixinTyped


def get_dunders(cls : "type[SqlTableMixinTyped]"):

    attrs = {
        k: v for k, v in cls.__dict__.items()
        if not k.startswith("__") and not callable(v)
    }

    namespace = vars(cls)
    tablename = namespace.get("__tablename__") or cls.__name__

    columns  = []
    colnames = []
    types    = []
    primary  = []

    for name, obj in attrs.items():
        
        if name.startswith("_") or name.endswith("_"):
            continue

        if not isinstance(obj, Column):
            raise ValueError

        columns.append(obj)
        types.append(f"{obj.sql_type} NOT NULL" if not obj.nullable else obj.sql_type)
        colnames.append(obj.name)

        if obj.primary:
            primary.append(obj.name)

    return (
        tablename,
        tuple(columns),
        tuple(colnames),
        tuple(primary),
        tuple(types),
    )


def register_custom_types(columns : Sequence[Column]):

    needs_detect = False

    for col in columns:

        _type = col._type

        if is_custom_type(_type):
            register_type(_type)
            needs_detect = True

        elif _type in REGISTRY_MAP:
            REGISTRY_MAP[_type]()
            needs_detect = True

    return needs_detect

