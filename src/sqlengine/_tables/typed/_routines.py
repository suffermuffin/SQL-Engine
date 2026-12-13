from typing import TYPE_CHECKING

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
        types.append(obj.sql_type)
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
