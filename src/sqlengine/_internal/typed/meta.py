from typing import Any
from ..base.table import BasicMixin
from .column import Column


class TypedMeta(type):

    def __init__(cls, name: str, bases: tuple[type, ...], dict: dict[str, Any], /, **kwds: Any) -> None:
        super().__init__(name, bases, dict, **kwds)

        if not bases or bases == (object,) or bases == (object, BasicMixin):
            return

        attrs = {
            k: v for k, v in cls.__dict__.items()
            if not k.startswith("__") and not callable(v)
        }

        tablename = cls.__tablename__ if \
            hasattr(cls, "__tablename__") and cls.__tablename__ is not None\
            else cls.__name__

        columns = []

        for name, obj in attrs.items():
            
            print(repr(obj))

            if name.startswith("_") or name.endswith("_"):
                continue

            if not isinstance(obj, Column):
                raise ValueError

            columns.append(obj)

        cls.__columns__ = tuple(columns)
        cls.__tablename__ = tablename