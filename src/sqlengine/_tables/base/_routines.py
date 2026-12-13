from typing import TYPE_CHECKING
from collections import Counter

from sqlengine.exceptions import TableDeclarationError

if TYPE_CHECKING:
    from .table import BasicMixin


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

    return None