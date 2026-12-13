from typing import TYPE_CHECKING, Any

from .column import Column

if TYPE_CHECKING:
    from .table import SqlTableMixinTyped


def get_dunders(cls : "type[SqlTableMixinTyped]") -> dict[str, Any]:

    columns  = list(getattr(cls, "__columns__",  []))
    colnames = list(getattr(cls, "__colnames__", []))
    sqltypes = list(getattr(cls, "__sqltypes__", []))
    pytypes  = list(getattr(cls, "__pytypes__",  []))
    primary  = list(getattr(cls, "__primary__",  []))
    
    namespace = vars(cls)
    tablename = namespace.get("__tablename__") or cls.__name__

    for name, obj in namespace.items():
        
        if name.startswith("_") or not isinstance(obj, Column):
            continue

        columns.append(obj)
        sqltypes.append(obj.sql_type)
        pytypes.append(obj.type_)
        colnames.append(obj.name)

        if obj.primary:
            primary.append(obj.name)

    out = {
        "tablename": tablename,
        "colnames" : tuple(colnames),
        "primary"  : tuple(primary),
        "sqltypes" : tuple(sqltypes),
        "pytypes"  : tuple(pytypes),
        "columns"  : tuple(columns)
    }

    return out
