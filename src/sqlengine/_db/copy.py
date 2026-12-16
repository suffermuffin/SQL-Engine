import os
import sqlite3
from contextlib import closing
from pathlib import Path

from sqlengine._sql.gen import quote, values_placeholder
from sqlengine.exceptions import SqlEngineError


def copy_table(
        source : str | Path,
        target : str | Path,
        tablename : str,
        overwrite : bool = False
    ) -> None:
    """
    Copies table with its rows and indexes from one database to another in a
    single transaction: if anything fails, `target` is left as it was.

    The table is created from its original SQL. `CREATE TABLE ... AS SELECT`
    would lose primary key, constraints and indexes.

    Args:
        source (str | Path): Database to copy from
        target (str | Path): Database to copy to
        tablename (str): Name of the table
        overwrite (bool = `False`): If `True`, replaces existing table in `target`
    """

    if os.path.realpath(source) == os.path.realpath(target):
        raise SqlEngineError(f"Can't copy table `{tablename}` to its own database {target}")

    name = quote(tablename)

    # Two connections and not `ATTACH`: in-memory connection would open attached file
    # as another in-memory database. Types are not detected, so values are copied as is
    with (
        closing(sqlite3.connect(source, uri=True)) as src,
        closing(sqlite3.connect(target, uri=True, isolation_level=None)) as dst
    ):
        # Indexes without `sql` are created automatically from table constraints
        objects = src.execute(
            "SELECT type, sql FROM sqlite_master "
            "WHERE tbl_name = ? COLLATE NOCASE AND type IN ('table', 'index') AND sql IS NOT NULL",
            (tablename, )
        ).fetchall()

        tables  = [ddl for type_, ddl in objects if type_ == "table"]
        indexes = [ddl for type_, ddl in objects if type_ == "index"]

        if not tables:
            raise SqlEngineError(f"Table `{tablename}` does not exist in {source}")

        with dst:
            dst.execute("BEGIN IMMEDIATE")

            exists = dst.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
                (tablename, )
            ).fetchone()

            if exists and not overwrite:
                raise SqlEngineError(f"Table `{tablename}` already exists in {target}")

            dst.execute(f"DROP TABLE IF EXISTS {name}")
            dst.execute(tables[0])

            rows = src.execute(f"SELECT * FROM {name}")
            dst.executemany(f"INSERT INTO {name} VALUES {values_placeholder(len(rows.description))}", rows)

            for ddl in indexes:
                dst.execute(ddl)
