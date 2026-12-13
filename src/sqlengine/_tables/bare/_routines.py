import inspect

from typing import get_origin, get_args
from typing import TYPE_CHECKING, Any

from sqlengine.exceptions import TableDeclarationError

from sqlengine._types.adapters import pytype_to_sqltype
from .primary import Primary

if TYPE_CHECKING:
    from .table import SqlTableMixinBare


def get_dunders(cls : "type[SqlTableMixinBare]") -> dict[str, Any]:

    annotations = inspect.get_annotations(cls)
    namespace = vars(cls)

    tablename = namespace.get("__tablename__") or cls.__name__

    colnames = list(getattr(cls, "__colnames__", []))
    sqltypes = list(getattr(cls, "__sqltypes__", []))
    pytypes  = list(getattr(cls, "__pytypes__",  []))
    primary  = list(getattr(cls, "__primary__",  []))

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
            pytypes.append(type_)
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
        pytypes.append(primary_type)
        primary.append(name)

    out = {
        "tablename": tablename,
        "colnames" : tuple(colnames),
        "primary"  : tuple(primary),
        "sqltypes" : tuple(sqltypes),
        "pytypes"  : tuple(pytypes),
    }

    return out
