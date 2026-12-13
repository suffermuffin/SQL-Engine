from typing import TypeGuard

from .custom import CustomType

def is_custom_type(type_: type | type[CustomType]) -> TypeGuard[type[CustomType]]:
    """ returns `True` if passed type follows `CustomType` protocol """
    return (
        type_ not in (str, int, float, bytes, bool)
        and isinstance(type_, type)
        and hasattr(type_, "from_sql")
        and hasattr(type_, "to_sql")
    )