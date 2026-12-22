from typing import Any
from datetime import datetime

from .custom import CustomType

type SqlValue   = None | str | int | float | bytes | datetime | CustomType
type SqlRow     = tuple[SqlValue, ...]
type SqlType    = type[str | int | float | bytes | bool | CustomType]
type FetchRow   = tuple[Any, ...]