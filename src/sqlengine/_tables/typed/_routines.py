from typing import TYPE_CHECKING, Sequence

from sqlengine._common.types import register_type, is_custom_type, REGISTRY_MAP
from sqlengine._common.connection import ConnectionManager

from .column import Column

if TYPE_CHECKING:
    from .table import SqlTableMixinTyped


def get_dunders(cls : "type[SqlTableMixinTyped]"):

    attrs = {
        k: v for k, v in cls.__dict__.items()
        if not k.startswith("__") and not callable(v)
    }

    namespace = vars(cls)
    tablename = namespace.get("__tablename__") or cls.__name__

    columns  = []
    colnames = []
    types    = []
    primary  = []

    for name, obj in attrs.items():
        
        if name.startswith("_") or name.endswith("_"):
            continue

        if not isinstance(obj, Column):
            raise ValueError

        columns.append(obj)
        types.append(f"{obj.sql_type} NOT NULL" if not obj.nullable else obj.sql_type)
        colnames.append(obj.name)

        if obj.primary:
            primary.append(obj.name)

    return (
        tablename,
        tuple(columns),
        tuple(colnames),
        tuple(primary),
        tuple(types),
    )


def register_custom_types(columns : Sequence[Column]):

    needs_detect = False

    for col in columns:

        _type = col._type

        if is_custom_type(_type):
            register_type(_type)
            needs_detect = True

        elif _type in REGISTRY_MAP:
            REGISTRY_MAP[_type]()
            needs_detect = True

    return needs_detect


def copy_table_to_mem[T : "SqlTableMixinTyped"](source : T) -> T:

    if not source.exists():
        raise ValueError

    source_db = source.database
    tablename = source.tablename

    conman = ConnectionManager(":memory:", **source.connection.params)
    
    conman.execute(f"ATTACH DATABASE '{source_db}' AS disk_db")
    
    create_table_sql = conman.fetchone(f"SELECT sql FROM disk_db.sqlite_master WHERE type='table' AND name='{tablename}'")
    
    assert create_table_sql

    create_table_sql = create_table_sql[0]
    
    conman.execute(create_table_sql)
    conman.execute(f"INSERT INTO main.{tablename} SELECT * FROM disk_db.{tablename}")

    rows = conman.fetchall(
        f"SELECT sql FROM disk_db.sqlite_master WHERE type='index' AND tbl_name='{tablename}' AND sql IS NOT NULL"
    )

    for row in rows:
        conman.execute(row[0])

    new_inst = source._from_manager(conman)
    return new_inst