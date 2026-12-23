""" Code generation of typed tables from `Schema` """
import importlib.util
import os
import sys
import tempfile
import types
import unittest
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest import mock

from src.base import CHINOOK_DB, ensure_chinook, main

from sqlengine.schema import Schema, get_database_tablenames, get_table_schema
from sqlengine.typed import SqlTableMixinTyped
from sqlengine.utils import insert_typed_table, render_typed_table, write_typed_table


def make_schema(
        tablename : str = "orders",
        columns   : tuple[str, ...] = ("id", "note"),
        sqltypes  : tuple[str, ...] = ("INTEGER NOT NULL", "TEXT"),
        primary   : tuple[str, ...] = ("id",),
    ) -> Schema:
    return Schema(tablename=tablename, columns=columns, sqltypes=sqltypes, primary=primary)


def exec_code(code : str) -> dict[str, Any]:
    namespace : dict[str, Any] = {}
    exec(code, namespace)
    return namespace


class TestRender(unittest.TestCase):

    def test_basic(self) -> None:
        code = render_typed_table(make_schema())
        self.assertEqual(code, (
            "from sqlengine.typed import SqlTableMixinTyped, Column\n"
            "\n\n"
            "class Orders(SqlTableMixinTyped[int, str | None]):\n"
            "\n"
            "    id = Column(int, primary=True)\n"
            "    note = Column(str, nullable=True)\n"
        ))


    def test_generated_code_runs(self) -> None:
        schema = make_schema(
            tablename="order_items",
            columns=("Item ID", "created_at", "Price"),
            sqltypes=("INTEGER NOT NULL", "DATETIME", "REAL NOT NULL"),
            primary=("Item ID",),
        )
        cls = exec_code(render_typed_table(schema))["OrderItems"]

        self.assertTrue(issubclass(cls, SqlTableMixinTyped))
        self.assertEqual(cls.__tablename__, "order_items")
        self.assertEqual(tuple(cls.__colnames__), schema["columns"])
        self.assertEqual(tuple(cls.__primary__), schema["primary"])


    def test_default_types(self) -> None:
        sqltypes = ("INTEGER", "VARCHAR(20)", "CLOB", "BLOB", "REAL", "DOUBLE", "FLOAT", "NUMERIC")
        expected = ("int", "str", "str", "bytes", "float", "float", "float", "float")
        schema = make_schema(
            columns=tuple(f"c{i}" for i in range(len(sqltypes))),
            sqltypes=tuple(t + " NOT NULL" for t in sqltypes),
            primary=(),
        )
        code = render_typed_table(schema)

        self.assertIn(f"SqlTableMixinTyped[{', '.join(expected)}]", code)


    def test_datetime_import(self) -> None:
        schema = make_schema(columns=("id", "at"), sqltypes=("INTEGER NOT NULL", "DATETIME"))
        code = render_typed_table(schema)

        self.assertTrue(code.startswith(
            "from datetime import datetime\n"
            "from sqlengine.typed import SqlTableMixinTyped, Column\n"
        ))
        self.assertIn("at = Column(datetime, nullable=True)", code)


    def test_no_extra_imports_for_builtins(self) -> None:
        code = render_typed_table(make_schema())
        imports = [line for line in code.splitlines() if line.startswith("from ")]

        self.assertEqual(imports, ["from sqlengine.typed import SqlTableMixinTyped, Column"])


    def test_type_map(self) -> None:
        schema = make_schema(
            columns=("id", "price", "coords"),
            sqltypes=("INTEGER NOT NULL", "DECIMAL(10,2) NOT NULL", "POINT NOT NULL"),
        )
        code = render_typed_table(schema, type_map={"DECIMAL": Decimal, "POINT": "Point", "INTEGER": str})

        self.assertIn("from decimal import Decimal\n", code)
        self.assertIn("price = Column(Decimal)", code)
        self.assertIn("coords = Column(Point)", code)
        self.assertIn("id = Column(str, primary=True)", code)
        self.assertNotIn("import Point", code)


    def test_unknown_type_is_quoted(self) -> None:
        schema = make_schema(columns=("id", "x"), sqltypes=("INTEGER NOT NULL", "GEOMETRY NOT NULL"))
        code = render_typed_table(schema)

        self.assertIn('x = Column("GEOMETRY")', code)


    def test_tablename(self) -> None:
        cases = {
            "orders"      : ("Orders", None),
            "InvoiceLine" : ("InvoiceLine", None),
            "ORDERS"      : ("ORDERS", None),
            "order_items" : ("OrderItems", "order_items"),
            "meal_Plan"   : ("MealPlan", "meal_Plan"),
        }
        for tablename, (classname, dunder) in cases.items():
            with self.subTest(tablename=tablename):
                code = render_typed_table(make_schema(tablename=tablename))
                self.assertIn(f"class {classname}(", code)
                if dunder is None:
                    self.assertNotIn("__tablename__", code)
                else:
                    self.assertIn(f'__tablename__ = "{dunder}"', code)


    def test_column_names(self) -> None:
        schema = make_schema(
            columns=("Id", "First Name", "2nd_value", "insert", "lastName"),
            sqltypes=("INTEGER NOT NULL",) * 5,
            primary=("id",),
        )
        code = render_typed_table(schema)

        self.assertIn("Id = Column(int, primary=True)\n", code)
        self.assertIn('First_Name = Column(int, name="First Name")', code)
        self.assertIn('nd_value = Column(int, name="2nd_value")', code)
        self.assertIn('insert_ = Column(int, name="insert")', code)
        self.assertIn("lastName = Column(int)\n", code)


    def test_column_snake_case(self) -> None:
        schema = make_schema(
            columns=("Id", "FirstName", "HTTPStatus"),
            sqltypes=("INTEGER NOT NULL",) * 3,
            primary=("Id",),
        )
        code = render_typed_table(schema, column_snake_case=True)

        self.assertIn("id = Column(int, primary=True)\n", code)
        self.assertIn('first_name = Column(int, name="FirstName")', code)
        self.assertIn('http_status = Column(int, name="HTTPStatus")', code)


    def test_tab(self) -> None:
        code = render_typed_table(make_schema(tablename="order_items"), tab="\t")

        self.assertIn('\n\t__tablename__ = "order_items"\n', code)
        self.assertIn("\n\tid = Column(int, primary=True)\n", code)


    def test_chinook(self) -> None:
        ensure_chinook()

        for tablename in get_database_tablenames(CHINOOK_DB):
            schema = get_table_schema(CHINOOK_DB, tablename)
            assert schema is not None
            for snake_case in (False, True):
                with self.subTest(tablename=tablename, snake_case=snake_case):
                    code = render_typed_table(schema, column_snake_case=snake_case)
                    namespace = exec_code(code)
                    cls = next(
                        v for v in namespace.values()
                        if isinstance(v, type) and issubclass(v, SqlTableMixinTyped)
                        and v is not SqlTableMixinTyped
                    )
                    # sqlite names are case insensitive, so codegen keeps only differing names
                    self.assertEqual(cls.__tablename__.lower(), tablename.lower())
                    self.assertEqual(
                        tuple(c.lower() for c in cls.__colnames__),
                        tuple(c.lower() for c in schema["columns"]),
                    )


class TestWrite(unittest.TestCase):

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir    = Path(tmp.name)
        self.schema = make_schema()
        self.code   = render_typed_table(self.schema)


    def test_new_file(self) -> None:
        target = self.dir / "orders.py"
        path = write_typed_table(self.schema, target)

        self.assertEqual(path, target)
        self.assertEqual(target.read_text(encoding="utf-8"), self.code)


    def test_str_path(self) -> None:
        target = os.path.join(self.dir, "orders.py")
        path = write_typed_table(self.schema, target)

        self.assertEqual(path, Path(target))
        self.assertTrue(path.exists())


    def test_render_options_passed(self) -> None:
        target = self.dir / "orders.py"
        write_typed_table(self.schema, target, tab="\t")

        self.assertEqual(target.read_text(encoding="utf-8"), render_typed_table(self.schema, tab="\t"))


    def test_existing_file_without_overwrite(self) -> None:
        target = self.dir / "orders.py"
        target.write_text("keep me")

        with self.assertRaises(FileExistsError):
            write_typed_table(self.schema, target)
        self.assertEqual(target.read_text(), "keep me")


    def test_existing_file_with_overwrite(self) -> None:
        target = self.dir / "orders.py"
        target.write_text("replace me")
        write_typed_table(self.schema, target, overwrite=True)

        self.assertEqual(target.read_text(encoding="utf-8"), self.code)


    def test_missing_directory_not_created(self) -> None:
        target = self.dir / "missing" / "nested" / "orders.py"

        with self.assertRaises(FileNotFoundError):
            write_typed_table(self.schema, target)
        self.assertFalse((self.dir / "missing").exists())


    def test_module_target(self) -> None:
        mod_path = self.dir / "throwaway_mod.py"
        mod_path.write_text("X = 1\n")
        spec = importlib.util.spec_from_file_location("throwaway_mod", mod_path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        with self.assertRaises(FileExistsError):
            write_typed_table(self.schema, module)
        self.assertEqual(mod_path.read_text(), "X = 1\n")

        path = write_typed_table(self.schema, module, overwrite=True)
        self.assertEqual(path, mod_path)
        self.assertEqual(mod_path.read_text(encoding="utf-8"), self.code)


    def test_module_without_file(self) -> None:
        with self.assertRaises(ValueError):
            write_typed_table(self.schema, sys, overwrite=True)


class TestInsert(unittest.TestCase):

    def setUp(self) -> None:
        self.schema = make_schema()


    def fake_ipython(self, shell : Any) -> types.ModuleType:
        module = types.ModuleType("IPython")
        module.get_ipython = lambda: shell  # type: ignore[attr-defined]
        return module


    def test_ipython_not_installed(self) -> None:
        with mock.patch.dict(sys.modules, {"IPython": None}):
            with self.assertRaisesRegex(RuntimeError, "not installed"):
                insert_typed_table(self.schema)


    def test_no_kernel(self) -> None:
        with mock.patch.dict(sys.modules, {"IPython": self.fake_ipython(None)}):
            with self.assertRaisesRegex(RuntimeError, "Not running"):
                insert_typed_table(self.schema)


    def test_sets_next_input(self) -> None:
        shell = mock.Mock()
        with mock.patch.dict(sys.modules, {"IPython": self.fake_ipython(shell)}):
            insert_typed_table(self.schema)
            insert_typed_table(self.schema, replace=True, tab="\t")

        self.assertEqual(shell.set_next_input.call_args_list, [
            mock.call(render_typed_table(self.schema), replace=False),
            mock.call(render_typed_table(self.schema, tab="\t"), replace=True),
        ])


if __name__ == "__main__":
    main()
