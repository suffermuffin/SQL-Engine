""" Default adapters """
from sqlite3 import register_converter

BOOL_SQL = "BOOLEAN"

def register_boolean():
    register_converter(BOOL_SQL, lambda x: bool(int(x)))


REGISTRY_MAP = {
    bool : register_boolean,
    bool | None : register_boolean
}