from typing import TypedDict


class Schema(TypedDict):
    tablename : str
    columns   : tuple[str, ...]
    sqltypes  : tuple[str, ...]
    primary   : tuple[str, ...]