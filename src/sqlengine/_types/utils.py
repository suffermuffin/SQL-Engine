from collections.abc import Sequence
from typing import Any, TypeGuard

from .custom import CustomType


def is_custom_type(type_: type | type[CustomType]) -> TypeGuard[type[CustomType]]:
    """ returns `True` if passed type follows `CustomType` protocol """
    return (
        type_ not in (str, int, float, bytes, bool)
        and isinstance(type_, type)
        and hasattr(type_, "from_sql")
        and hasattr(type_, "to_sql")
    )


def assert_str_seq(*val : Sequence[Any]):
    """ Raises TypeError if Sequence[str] is plain str """
    for v in val:
        if isinstance(v, str):
            raise TypeError("Expected list-like sequence, not `str`")