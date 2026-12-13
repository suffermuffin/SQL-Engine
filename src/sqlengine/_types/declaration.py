from typing import Any
from .custom import CustomType


type SqlValue   = None | str | int | float | bytes | CustomType
type SqlRow     = tuple[SqlValue, ...]
type SqlType    = type[str | int | float | bytes | bool | CustomType]
type FetchRow   = tuple[Any, ...]