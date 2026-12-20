import os
import sqlite3
from typing import overload

from sqlengine._core.schema import Schema
from sqlengine._tables.bare import SqlTableMixinBare


def get_database_tablenames(database : str, cursor : sqlite3.Cursor | None = None) -> list[str]:
    """ Returns all table names of provided `database` path """

    query = (
        "SELECT name FROM sqlite_schema WHERE "
        "type = 'table' AND name NOT LIKE 'sqlite_%';"
    )

    if cursor:
        cursor.execute(query)
        names_raw = cursor.fetchall()

    else:
        with sqlite3.connect(database) as conn:
            cursor = conn.cursor()
            cursor.execute(query)
            names_raw = cursor.fetchall()
    
    return [name[0] for name in names_raw if name[0] is not None]
        

def get_table_schema(database : str, tablename : str, cursor : sqlite3.Cursor | None = None) -> Schema | None:
    """ Constructs `Schema` from provided `database` and `tablename` if this table exists """
    
    query = "SELECT * FROM pragma_table_info(?);"

    if cursor:
        cursor.execute(query, (tablename,))
        column_types = cursor.fetchall()
    
    else:
        with sqlite3.connect(database) as conn:
            cur = conn.cursor()
            cur.execute(query, (tablename,))
            column_types = cur.fetchall()
    
    if not column_types:
        return None

    columns, types, primary = [], [], []

    for it in column_types:
        columns.append(it[1])
        types.append(it[2] + " NOT NULL" if it[3] else it[2])
        if it[-1] > 0:
            primary.append(it[1])

    return Schema(
        tablename=tablename, 
        columns=tuple(columns), 
        sqltypes=tuple(types), 
        primary=tuple(primary)
    )


def get_database_schemas(database : str) -> list[Schema]:
    """ Reads provided `database` path and outputs gathered schemas of tables inside it """

    if not os.path.exists(database):
        raise FileNotFoundError(f"File not exists: {database}")
    
    with sqlite3.connect(database) as conn:
        cursor = conn.cursor()
        names  = get_database_tablenames(database, cursor)
        
        schemas = (get_table_schema(database, table_name, cursor) for table_name in names)
        
    return [sh for sh in schemas if sh]


def table_from_schema(database : str, schema : Schema, **kwargs) -> SqlTableMixinBare:
    """ Dynamically builds class from provided schema """
    
    new_class = type(
        schema["tablename"],
        (SqlTableMixinBare,),
        {
            "__tablename__": schema["tablename"],
            "__colnames__" : schema["columns"],
            "__sqltypes__" : schema["sqltypes"],
            "__primary__"  : schema["primary"],
        }
    )
    return new_class(database, **kwargs)


@overload
def tables_from_database(database : str, tablename : str, **kwargs) -> SqlTableMixinBare: ...
@overload
def tables_from_database(database : str, tablename : None = None, **kwargs) -> list[SqlTableMixinBare]: ...

def tables_from_database(database : str, tablename : str | None = None, **kwargs) -> list[SqlTableMixinBare] | SqlTableMixinBare:
    """ Dynamically builds table class(es) from provided database """
    
    schemas = get_database_schemas(database)
    
    if len(schemas) < 1:
        raise sqlite3.DatabaseError(f"No schemas in {database}")
    
    if not tablename:
        return [table_from_schema(database, schema, **kwargs) for schema in schemas]
    
    schema_map = {schema["tablename"] : schema for schema in schemas}
    target_schema = schema_map.get(tablename, None)
    
    if not target_schema:
        raise sqlite3.DatabaseError(f"No tablename `{tablename}` in {database}. Available tables: {list(schema_map.keys())}")
    
    return table_from_schema(database, target_schema, **kwargs)
