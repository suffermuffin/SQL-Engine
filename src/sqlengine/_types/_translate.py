from sqlengine._config import SQL_BOOL, SQL_DATETIME
from datetime import datetime

from sqlite3 import register_converter, register_adapter


def register_boolean():
    register_converter(SQL_BOOL, lambda x: bool(int(x)))


def register_datetime():
    register_adapter(datetime, lambda x: x.isoformat())
    register_converter(
        SQL_DATETIME, 
        lambda x: datetime.fromisoformat(x.decode("utf-8"))
    )


