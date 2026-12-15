""" Custom type protocol """
from typing import Protocol, Self


class CustomType(Protocol):
    
    @classmethod
    def from_sql(cls, sql : bytes) -> Self: 
        """ Method that accepts bytes and returns object instance """
        ...

    def to_sql(self) -> int | float | str | bytes | None: 
        """ Method that converts object instance to native sqlite3 value """
        ...