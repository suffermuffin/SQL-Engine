""" Typed tables: columns, clauses, statements and `table[...]` syntax """
import os
import sqlite3
import unittest
import warnings

from src.base import TEST_CSV, TEST_DIR, main
from src.tables import COORDS_DATA, CoordinatesTyped, Point

from sqlengine import exceptions
from sqlengine.typed import Column, SqlTableMixinTyped


class Users(SqlTableMixinTyped[int, str, int | None]):
    ID   = Column(int, primary=True)
    name = Column(str)
    boss = Column(int, nullable=True)


USERS_DATA = [(1, "a", None), (2, "b", 1), (3, "b", 1), (4, "c", 2)]


class UsersTestCase(unittest.TestCase):

    Users = Users

    def setUp(self) -> None:
        self.table = Users(":memory:")
        self.table.insertmany(USERS_DATA)
        self.addCleanup(self.table.connection.close)


    def ids(self, clause) -> list[int]:
        """ IDs of rows that match the clause """
        return [idx for idx, in self.table.select(Users.ID).where(clause).order_by(Users.ID).fetch]


class TestTypedDeclaration(unittest.TestCase):

    def test_schema(self):

        class AllTypes(SqlTableMixinTyped):
            a = Column(int, primary=True)
            b = Column(str, primary=True)
            c = Column(float, nullable=True)
            d = Column(bytes)
            e = Column(bool)
            f = Column(Point, nullable=True)

        self.assertEqual(AllTypes.__tablename__, "AllTypes")
        self.assertEqual(AllTypes.__colnames__, ("a", "b", "c", "d", "e", "f"))
        self.assertEqual(AllTypes.__primary__, ("a", "b"))
        self.assertEqual(AllTypes.__sqltypes__, (
            "INTEGER NOT NULL", "TEXT NOT NULL", "REAL", "BLOB NOT NULL", "BOOLEAN NOT NULL", "POINT"
        ))


    def test_column_name(self):

        class Renamed(SqlTableMixinTyped):
            idx   = Column(int, primary=True)
            name_ = Column(str, name="username")

        table = Renamed(":memory:")
        table.insert(1, "a")

        self.assertEqual(table.colnames, ("idx", "username"))
        self.assertEqual(table.select(Renamed.name_).where(Renamed.name_ == "a").fetch.all(), [("a",)])


    def test_inheritance(self):

        class Parent(SqlTableMixinTyped):
            ID = Column(int, primary=True)

        class Child(Parent):
            name = Column(str)

        self.assertEqual(Parent.__colnames__, ("ID",))
        self.assertEqual(Child.__colnames__, ("ID", "name"))
        self.assertEqual(Child.__primary__, ("ID",))
        self.assertEqual(Child.__tablename__, "Child")

        table = Child(":memory:")
        table.insert(1, "a")
        self.assertEqual(table.select(Child.ID, Child.name).fetch.all(), [(1, "a")])


    def test_declaration_errors(self):

        with self.subTest("No columns"), self.assertRaises(exceptions.TableDeclarationError):
            class Empty(SqlTableMixinTyped):
                pass

        with self.subTest("Duplicate names"), self.assertRaises(exceptions.TableDeclarationError):
            class Duplicates(SqlTableMixinTyped):
                a = Column(int)
                b = Column(int, name="a")

        with self.subTest("Reserved table name"), self.assertRaises(exceptions.TableDeclarationError):
            class Table(SqlTableMixinTyped):
                a = Column(int)

        with self.subTest("Union instead of `nullable`"), self.assertRaises(exceptions.SqlEngineError):
            Column(int | None) # type: ignore[test]

        with self.subTest("Unsupported type"), self.assertRaises(exceptions.SqlEngineError):
            Column(list) # type: ignore[test]


    def test_generic_args(self):

        def declares(label : str, warns : bool, declare) -> None:
            with self.subTest(label):
                if warns:
                    with self.assertWarns(exceptions.GenericArgsWarning) as cm:
                        declare()
                    self.assertEqual(cm.filename, __file__)
                else:
                    with warnings.catch_warnings():
                        warnings.simplefilter("error", exceptions.GenericArgsWarning)
                        declare()

        def fewer_args():
            class T(SqlTableMixinTyped[int]):
                a = Column(int)
                b = Column(str)

        def more_args():
            class T(SqlTableMixinTyped[int, str, float]):
                a = Column(int)
                b = Column(str)

        def wrong_type():
            class T(SqlTableMixinTyped[int, str]):
                a = Column(int)
                b = Column(float)

        def missing_none():
            class T(SqlTableMixinTyped[int, str]):
                a = Column(int)
                b = Column(str, nullable=True)

        def extra_none():
            class T(SqlTableMixinTyped[int, str | None]):
                a = Column(int)
                b = Column(str)

        def parametrized_parent():
            class Parent(SqlTableMixinTyped[int]):
                a = Column(int)

            class Child(Parent):
                b = Column(str)

        declares("Fewer arguments than columns", True, fewer_args)
        declares("More arguments than columns", True, more_args)
        declares("Wrong type", True, wrong_type)
        declares("Nullable column, argument without None", True, missing_none)
        declares("Not null column, argument with None", True, extra_none)

        def bool_for_int():
            class T(SqlTableMixinTyped[int, int]):
                a = Column(int)
                b = Column(bool)

        declares("`bool` column, `int` argument", True, bool_for_int)

        def optional_and_any():
            from typing import Any, Optional

            class T(SqlTableMixinTyped[int, Optional[str], Any]):
                a = Column(int)
                b = Column(str, nullable=True)
                c = Column(float)

        def reparametrized_child():
            class Parent(SqlTableMixinTyped[int]):
                a = Column(int)

            class Child(Parent, SqlTableMixinTyped[int, str]):
                b = Column(str)

        def generic_base():
            class Base[V](SqlTableMixinTyped[int, V], abstract=True):
                a = Column(int, primary=True)

            class T(Base[str]):
                b = Column(str)

        def unparametrized():
            class T(SqlTableMixinTyped):
                a = Column(int)

        declares("Arguments without sql type (`Any`) skip the check", False, optional_and_any)
        declares("Child of parametrized parent is not checked", False, parametrized_parent)
        declares("Child re-parametrized", False, reparametrized_child)
        declares("User generic base is not checked", False, generic_base)
        declares("Unparametrized table is not checked", False, unparametrized)


    def test_not_null(self):
        table = Users(":memory:")
        table.insert(1, "a", None)

        with self.assertRaises(sqlite3.IntegrityError):
            table.insert(2, None, None) # type: ignore[test]


    def test_column_repr(self):
        self.assertEqual(repr(Users.ID), "Column(*ID[int])")
        self.assertEqual(repr(Users.boss), "Column(boss[int | None])")


    def test_converted_types(self):

        class Flags(SqlTableMixinTyped[int, bool, bool | None]):
            ID    = Column(int, primary=True)
            flag  = Column(bool)
            maybe = Column(bool, nullable=True)

        table = Flags(":memory:")
        table.insertmany([(1, True, None), (2, False, True)])

        rows = table.select.fetch.all()
        self.assertEqual(rows, [(1, True, None), (2, False, True)])
        self.assertIsInstance(rows[0][1], bool)
        self.assertEqual(table.select(Flags.ID).where(Flags.flag == True).fetch.all(), [(1,)])


    def test_custom_type(self):
        C = CoordinatesTyped
        table = C(":memory:")
        table.insertmany(COORDS_DATA)

        self.assertEqual(table.select.fetch.all(), COORDS_DATA)
        self.assertEqual(table.select(C.ID).where(C.coords == Point(3, 3)).fetch.all(), [(3,)])

        table.update(C.coords == Point(9, 9)).where(C.ID == 3).execute()
        self.assertEqual(table.select(C.coords).where(C.ID == 3).fetch.scalar(), Point(9, 9))


class TestTypedClauses(UsersTestCase):

    def test_operators(self):
        U = Users
        cases = [
            (U.ID == 2,                 '"ID" = ?',              (2,),    [2      ]),
            (U.ID != 2,                 '"ID" != ?',             (2,),    [1, 3, 4]),
            (U.ID > 2,                  '"ID" > ?',              (2,),    [3, 4   ]),
            (U.ID >= 2,                 '"ID" >= ?',             (2,),    [2, 3, 4]),
            (U.ID < 2,                  '"ID" < ?',              (2,),    [1      ]),
            (U.ID <= 2,                 '"ID" <= ?',             (2,),    [1, 2   ]),
            (U.boss == None,            '"boss" IS NULL',        (),      [1      ]),
            (U.boss != None,            '"boss" IS NOT NULL',    (),      [2, 3, 4]),
            (U.name.like("B%"),         '"name" LIKE ?',         ("B%",), [2, 3   ]),
            (U.ID.in_([1, 4]),          '"ID" IN (?, ?)',        (1, 4),  [1, 4   ]),
            (U.ID.in_([]),              '"ID" IN ()',            (),      [       ]),
            (U.ID.between(2, 3),        '"ID" BETWEEN ? AND ?',  (2, 3),  [2, 3   ]),
        ]

        for clause, query, args, ids in cases:
            with self.subTest(query):
                self.assertEqual(clause.build(), (query, args))
                self.assertEqual(self.ids(clause), ids)


    def test_column_to_column(self):
        U = Users
        self.table.insert(5, "d", 5)

        self.assertEqual((U.ID == U.boss).build(), ('"ID" = "boss"', ()))
        self.assertEqual(self.ids(U.ID == U.boss), [5])
        self.assertEqual(self.ids(U.ID > U.boss), [2, 3, 4])

        # columns and values mixed
        clause = U.ID.in_([1, U.boss])
        self.assertEqual(clause.build(), ('"ID" IN (?, "boss")', (1,)))
        self.assertEqual(self.ids(clause), [1, 5])


    def test_combined(self):
        U = Users
        either = (U.ID == 1) | (U.name == "b")

        self.assertEqual(either.build(), ('("ID" = ? OR "name" = ?)', (1, "b")))
        self.assertEqual(self.ids(either), [1, 2, 3])

        # grouping and order of the arguments are kept
        clause = either & (U.ID.between(2, 9) & (U.boss != None))
        self.assertEqual(clause.build(), (
            '(("ID" = ? OR "name" = ?) AND ("ID" BETWEEN ? AND ? AND "boss" IS NOT NULL))',
            (1, "b", 2, 9)
        ))
        self.assertEqual(self.ids(clause), [2, 3])


    def test_inverted(self):
        U = Users
        clause = (U.ID == 1) | (U.name == "b")

        self.assertEqual((~clause).build(), ('NOT ("ID" = ? OR "name" = ?)', (1, "b")))
        self.assertEqual(self.ids(~clause), [4])
        self.assertEqual(self.ids(~~clause), self.ids(clause))
        self.assertEqual(self.ids(~(U.ID == 1) & (U.ID < 4)), [2, 3])


    def test_ordering_against_none(self):
        for compare in (
            lambda: Users.boss > None,
            lambda: Users.boss >= None,
            lambda: Users.boss < None,
            lambda: Users.boss <= None,
        ):
            with self.assertRaises(exceptions.SqlEngineError):
                compare()


    def test_clause_errors(self):
        with self.assertRaises(TypeError):
            self.Users.name.in_("abc")

        # column that was never bound to a table has no name
        with self.assertRaises(ValueError):
            (Column(int) > 3).build()


class TestTypedSelect(UsersTestCase):

    def test_columns(self):
        U, table = Users, self.table

        self.assertEqual(table.select.fetch.all(), USERS_DATA)
        self.assertEqual(table.select().fetch.all(), USERS_DATA)
        self.assertEqual(table.select(U.name, U.ID).fetch.first(), ("a", 1))
        self.assertEqual(list(table.select(U.ID)), [(1,), (2,), (3,), (4,)])

        # string columns switch to the bare select
        self.assertEqual(table.select("ID").where.eq("name", "c").then.fetch.all(), [(4,)])

        with self.assertRaises(TypeError):
            table.select(U.ID, "name") # type: ignore[test]


    def test_order_and_limit(self):
        U, table = Users, self.table

        rows = table.select(U.ID).order_by(U.name, ascending=False).order_by(U.ID, ascending=False).fetch.all()
        self.assertEqual(rows, [(4,), (3,), (2,), (1,)])

        self.assertEqual(table.select.limit(2).fetch.all(), USERS_DATA[:2])
        self.assertEqual(table.select.limit(2, 1).fetch.all(), USERS_DATA[1:3])
        self.assertEqual(table.select.order_by(U.ID, False).limit(1).fetch.all(), USERS_DATA[-1:])


    def test_statements_are_independent(self):
        U, select = Users, self.table.select

        self.assertEqual(len(select.where(U.ID == 1).fetch.all()), 1)
        self.assertEqual(len(select.limit(2).fetch.all()), 2)
        self.assertEqual(len(select.fetch.all()), len(USERS_DATA))


    def test_aggregates(self):
        U, table = Users, self.table

        row = table.select(
            U.ID.count(), U.boss.count(), U.ID.sum(), U.ID.avg(), U.ID.min(), U.name.max()
        ).fetch.one()
        self.assertEqual(row, (4, 3, 10, 2.5, 1, "c"))

        # on empty result
        row = table.select(U.ID.count(), U.ID.sum(), U.ID.max()).where(U.ID > 100).fetch.one()
        self.assertEqual(row, (0, None, None))


    def test_total(self):
        U, table = Users, self.table

        # same as SUM, but always a float; NULLs are skipped
        total, total_boss = table.select(U.ID.total(), U.boss.total()).fetch.one()
        self.assertEqual((total, total_boss), (10.0, 4.0))
        self.assertIsInstance(total, float)

        # 0.0 instead of NULL: no matching rows, only NULLs, empty table
        row = table.select(U.ID.total(), U.ID.sum()).where(U.ID > 100).fetch.one()
        self.assertEqual(row, (0.0, None))
        self.assertEqual(table.select(U.boss.total()).where(U.boss == None).fetch.scalar(), 0.0)

        empty = Users(":memory:")
        self.addCleanup(empty.connection.close)
        self.assertEqual(empty.select(U.ID.total(), U.ID.sum()).fetch.one(), (0.0, None))


    def test_group_by_having(self):
        U = self.Users
        rows = self.table.select(U.name, U.ID.count())\
            .where(U.ID > 1)\
            .group_by(U.name)\
            .having(U.ID.count() > 1)\
            .fetch.all()

        self.assertEqual(rows, [("b", 2)])


    def test_all_clauses_args_order(self):
        U = Users
        select = self.table.select(U.boss, U.ID.count())\
            .limit(3, 1)\
            .having(U.ID.count() < 5)\
            .order_by(U.ID.count())\
            .group_by(U.boss)\
            .where(U.ID > 1)

        query, args = select.build()
        self.assertEqual(query, (
            'SELECT "boss", COUNT("ID") FROM "Users" WHERE "ID" > ? GROUP BY "boss" '
            'HAVING COUNT("ID") < ? ORDER BY COUNT("ID") ASC LIMIT ? OFFSET ?'
        ))
        self.assertEqual(args, (1, 5, 3, 1))
        self.assertEqual(select.fetch.all(), [(1, 2)])


    def test_getitem(self):
        U, table = Users, self.table

        cases = [
            ("clause",           table[U.ID == 4],                   [(4, "c", 2)]),
            ("column",           table[U.ID],                        [(1,), (2,), (3,), (4,)]),
            ("columns",          table[U.ID, U.name],                [(1, "a"), (2, "b"), (3, "b"), (4, "c")]),
            ("column : clause",  table[U.name : U.ID == 4],          [("c",)]),
            ("columns : clause", table[(U.name, U.boss) : U.ID > 3], [("c", 2)]),
            (": clause",         table[: U.ID == 4],                 [(4, "c", 2)]),
            (":",                table[:],                           USERS_DATA),
        ]

        for label, select, expected in cases:
            with self.subTest(label):
                self.assertEqual(select.fetch.all(), expected)


    def test_getitem_errors(self):
        for key in (1, "ID", (), (Users.ID, "name"), slice(None, None, 2), slice((Users.ID, 1), None)):
            with self.subTest(key=key), self.assertRaises(exceptions.TableIndexError):
                self.table[key] # type: ignore[test]


class TestTypedMutations(UsersTestCase):

    def test_update(self):
        U, table = self.Users, self.table

        def row():
            return table.select.where(U.ID == 4).fetch.one()

        # column to column, mixed with a plain value
        table.update(U.boss == U.ID, U.name == "new").where(U.ID == 4).execute()
        self.assertEqual(row(), (4, "new", 4))

        table.update(U.boss == None).where(U.ID == 4).execute()
        self.assertEqual(row(), (4, "new", None))

        for setter in (U.boss > 1, U.boss.in_([1])):
            with self.assertRaises(exceptions.SqlEngineError):
                table.update(setter) # type: ignore[test]


    def test_update_without_where(self):
        self.table.update(Users.name == "x").execute()
        self.assertEqual(self.table.select(Users.name).fetch.all(), [("x",)] * 4)


    def test_update_accumulates_setters(self):
        U, table = Users, self.table

        update = table.update(U.name == "x")(U.boss == None).where(U.ID == 4)
        self.assertEqual(update.build(), (
            'UPDATE "Users" SET "name" = ?, "boss" = ? WHERE "ID" = ?;', ("x", None, 4)
        ))

        update.execute()
        self.assertEqual(table[U.ID == 4].fetch.one(), (4, "x", None))


    def test_update_without_setters(self):
        with self.assertRaises(exceptions.SqlEngineError):
            self.table.update.where(Users.ID == 1).execute()


    def test_delete(self):
        self.table.delete.where((Users.name == "b") & (Users.ID > 2)).execute()
        self.assertEqual(self.table.select.fetch.all(), [USERS_DATA[0], USERS_DATA[1], USERS_DATA[3]])

        with self.assertRaises(exceptions.SqlEngineError):
            self.table.delete.execute()
        self.assertEqual(len(self.table), 3)


    def test_reset(self):
        U, table = Users, self.table

        delete = table.delete.where(U.ID == 1)
        self.assertEqual(delete.build(), ('DELETE FROM "Users" WHERE "ID" = ?;', (1,)))

        # dropped clause must not turn into deletion of the whole table
        delete.reset()
        with self.assertRaises(exceptions.SqlEngineError):
            delete.execute()

        update = table.update(U.name == "x").where(U.ID == 1)
        update.reset()
        update(U.name == "y").where(U.ID == 2).execute()
        self.assertEqual(table.select(U.name).fetch.all(), [("a",), ("y",), ("b",), ("c",)])

        select = table.select(U.boss)\
            .where(U.ID > 1)\
            .group_by(U.boss)\
            .having(U.ID.count() > 1)\
            .order_by(U.boss)\
            .limit(1)
        
        select.reset()
        self.assertEqual(select.build(), table.select.build())


    def test_rollback(self):
        U, table = Users, self.table

        with self.assertRaises(ValueError), table.transaction():
            table.update(U.name == "x").where(U.ID == 1).execute()
            table.delete.where(U.ID > 1).execute()
            self.assertEqual(table.select.fetch.all(), [(1, "x", None)])
            raise ValueError

        self.assertEqual(table.select.fetch.all(), USERS_DATA)


class TestTypedConversions(UsersTestCase):

    def test_dicts(self):
        U, table = Users, self.table

        self.assertEqual(table[U.ID == 4].to_dicts(), [{"ID": 4, "name": "c", "boss": 2}])
        self.assertEqual(
            table.select(U.name, U.ID).where(U.ID > 2).to_dicts(),
            [{"name": "b", "ID": 3}, {"name": "c", "ID": 4}]
        )
        self.assertEqual(
            table.select(U.name, U.ID.count()).group_by(U.name).having(U.ID.count() > 1).to_dicts(),
            [{"name": "b", 'COUNT("ID")': 2}]
        )
        self.assertEqual(
            list(table.select(U.ID).limit(3).to_dicts(stream_batch_size=2)),
            [[{"ID": 1}, {"ID": 2}], [{"ID": 3}]]
        )

        # string columns return bare select
        self.assertEqual(table.select("ID").where.eq("ID", 1).then.to_dicts(), [{"ID": 1}])


    def test_csv(self):
        U = Users
        os.makedirs(TEST_DIR, exist_ok=True)
        self.addCleanup(os.remove, TEST_CSV)

        self.table.select(U.ID, U.boss).where(U.ID < 3).to_csv(TEST_CSV)

        with open(TEST_CSV) as file:
            self.assertEqual(file.read().splitlines(), ["ID,boss", "1,", "2,1"])


if __name__ == "__main__":
    main()
