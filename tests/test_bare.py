""" Bare tables: declaration, string based statements and clauses """
import sqlite3
import warnings
from collections import Counter

from src.base import CHINOOK_DB, TEST_CSV, TEST_DB, TableTestCase, ensure_chinook, main
from src.tables import COORDS_DATA, EMPLOYEES_DATA, coord_schema

from sqlengine import exceptions, schema
from sqlengine.bare import Primary, SqlTableMixinBare


class TestBareDeclaration(TableTestCase):

    def test_class_declaration(self):


        with self.subTest("Should raise TableDeclarationError error as N is not declared in columns"):
            with self.assertRaises(exceptions.TableDeclarationError):
                class EdgeCaseTable2(SqlTableMixinBare):
                    val : str
                    key : Primary[int]

                    __primary__ = ['N']


        with self.subTest("Should raise TableDeclarationError error as of double declaration of columns"):
            with self.assertRaises(exceptions.TableDeclarationError):
                class EdgeCaseTable3(SqlTableMixinBare):
                    val : str
                    key : Primary[int]

                    __colnames__ = ["val", "key"]
                    __types__    = [str, "INTEGER"]


        with self.subTest("Should raise TableDeclarationError error as of double declaration of primaries"):
            with self.assertRaises(exceptions.TableDeclarationError):
                class EdgeCaseTable4(SqlTableMixinBare):
                    val : str
                    key : Primary[int]

                    __primary__ = ["key"]


        with self.subTest("Should raise SqlEngineError as of wrong union"):
            with self.assertRaises(exceptions.SqlEngineError):
                class EdgeCaseTable6(SqlTableMixinBare):
                    val : str | int
                    key : Primary[int]

                table = EdgeCaseTable6(":memory:")


        with self.subTest("Should warn with GenericArgsWarning as generic arguments don't match annotations"):
            with self.assertWarns(exceptions.GenericArgsWarning):
                class EdgeCaseTable8(SqlTableMixinBare[int, str]):
                    key : Primary[int]
                    val : str | None


        with self.subTest("Should work with matching generic arguments"):
            with warnings.catch_warnings():
                warnings.simplefilter("error", exceptions.GenericArgsWarning)

                class EdgeCaseTable9(SqlTableMixinBare[int, str | None]):
                    key : Primary[int]
                    val : str | None


        with self.subTest("Should work, why not"):
            class EdgeCaseTable7(SqlTableMixinBare):
                val : str
                key : Primary[int | None]

            table = EdgeCaseTable7(":memory:")


        with self.subTest("Should work"):
            class EdgeCaseTable5(SqlTableMixinBare):

                __colnames__ = ["sql_col1", "sql_col2"]
                __sqltypes__ = ["NVARCHAR(160)", "REAL NOT NULL"]
                __primary__  = ["sql_col1"]

                val : str
                key : Primary[int]


            table = EdgeCaseTable5(TEST_DB).drop(True).spawn()

            self.assertEqual(table.sqltypes, tuple(["NVARCHAR(160)", "REAL NOT NULL", "TEXT NOT NULL", "INTEGER NOT NULL"]))

            with table.transaction():
                table.insert("sql_col1_value", 1.0, "val_value", 0)
                row = table.get('sql_col1_value', 0)

                self.assertEqual(row, ("sql_col1_value", 1.0, "val_value", 0))

                table.drop(True)


        with self.subTest("Custom Prime"):

            from datetime import datetime

            class DateTime(datetime):

                def to_sql(self) -> str:
                    return self.strftime("%Y-%m-%d %H:%M")

                @classmethod
                def from_sql(cls, sql : bytes):
                    return cls.fromisoformat(sql.decode('utf-8'))

                def __repr__(self):
                    return f"DateTime({self.time})"


            class ReservationIndex(SqlTableMixinBare):

                user_id : Primary[int]
                room_id : Primary[str]
                time_at : Primary[DateTime]
                user_name : str | None


            table = ReservationIndex(":memory:")
            time  = DateTime.now()

            with table.transaction(autocommit=False):

                table.spawn()
                table.insert(1, "loft_1", time, None)

                self.assertEqual(len(table), 1)

                dt = table.select("time_at").fetch.scalar()

                self.assertIsInstance(dt, DateTime)


    def test_sql_types(self):

        class SomeTable(SqlTableMixinBare):

            user_id : Primary[int]
            room_id : None  | int
            user_name : str | None
            id_room   : int
            name_user : str

        table = SomeTable(":memory:")

        self.assertEqual(
            table.sqltypes,
            (
                "INTEGER NOT NULL",
                "INTEGER",
                "TEXT",
                "INTEGER NOT NULL",
                "TEXT NOT NULL"
            )
        )


    def test_upsert_only_primary(self):

        class OnlyPrimary(SqlTableMixinBare):
            ID : Primary[int]

        table = OnlyPrimary(":memory:")
        table.upsert(1)
        table.upsert(1)
        self.assertEqual(table.select.fetch.all(), [(1,)])


class TestBareStatements(TableTestCase):

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        ensure_chinook()


    def test_getitem(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        self.assertEqual(table["name"].fetch.all(), [(row[1],) for row in COORDS_DATA])
        self.assertEqual(table["temp", "ID"].fetch.all(), [(row[3], row[0]) for row in COORDS_DATA])
        self.assertEqual(table["name"].where.eq("ID", 3).then.fetch.all(), [("loc3",)])

        # names are case-insensitive, same as in SQLite
        self.assertEqual(table["NAME"].build(), table.select("name").build())

        # `*` and aggregates are accepted, same as in `select`
        self.assertEqual(table["*"].fetch.all(), table.select("*").fetch.all())
        self.assertEqual(table["COUNT(*)"].fetch.scalar(), len(COORDS_DATA))
        self.assertEqual(table["ID", "MAX(temp)"].build(), table.select("ID", "MAX(temp)").build())


    def test_getitem_errors(self):
        # unknown columns and arbitrary SQL are rejected, so values can't get into the query
        for key in ("nme", ("ID", "nme"), "ID FROM Coordinates; --", 1, (), ("ID", 1), slice(1, 2)):
            with self.subTest(key=key), self.assertRaises(exceptions.TableIndexError):
                self.coord_table[key] # type: ignore[test]


    def test_select_conversions(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        select = table["ID", "name"].where.lt("ID", 2).then
        self.assertEqual(select.to_dicts(), [{"ID": 0, "name": "loc0"}, {"ID": 1, "name": "loc1"}])
        self.assertEqual(list(select.to_dicts(stream_batch_size=1)), [[row] for row in select.to_dicts()])

        select.to_csv(TEST_CSV)
        with open(TEST_CSV) as file:
            self.assertEqual(file.read().splitlines(), ["ID,name", "0,loc0", "1,loc1"])


    def test_delete(self):

        table = self.coord_table

        table.insertmany(COORDS_DATA)
        length_init = len(table)
        table.delete.where.eq("ID", 0).then.execute()
        length_after = len(table)
        self.assertEqual(length_init - 1, length_after)

        self.assertIsNone(table.get(0))


    def test_multiple_statements(self):

        table = self.coord_table

        table.insertmany(COORDS_DATA)
        table.delete.where.eq("ID", 0).then.execute()
        table.update.set("name", "new_loc").where.eq("ID", 1).then.execute()

        self.assertEqual(len(table), len(COORDS_DATA) - 1)

        self.assertEqual(table["name"].where.eq("ID", 1).then.fetch.scalar(), "new_loc")


    def test_statements_in_transaction(self):

        table = schema.table_from_schema(":memory:", coord_schema)

        with table.transaction():
            table.spawn()
            table.insertmany(COORDS_DATA)
            table.delete.where.eq("ID", 0).then.execute()
            table.update.set("name", "new_loc").where.eq("ID", 1).then.execute()

            self.assertEqual(len(table), len(COORDS_DATA) - 1)
            self.assertEqual(table["name"].where.eq("ID", 1).then.fetch.scalar(), "new_loc")


    def test_select_statements(self):
        table = schema.tables_from_database(CHINOOK_DB, "Customer")

        limit = 15

        with table.transaction():

            with self.subTest("limit"):
                rows = table.select.limit(limit).fetch.all()
                self.assertEqual(len(rows), limit)

            with self.subTest("Order, limit and column"):
                rows = table.select("CustomerId").limit(limit).order_by("CustomerId").fetch.all()
                self.assertEqual(len(rows), limit)
                for row, idx in zip(rows, range(1, limit+1)):
                    self.assertEqual(len(row), 1)
                    self.assertEqual(row[0], idx)


            with self.subTest("Complex expression"):

                rows = table\
                    .select("CustomerId", "Address", "City", "SupportRepId")\
                    .where\
                        .in_("SupportRepId", (3,4))\
                    .then\
                        .order_by("CustomerId")\
                        .limit(50)\
                        .fetch.all()


    def test_update_statement(self):
        _table  = schema.tables_from_database(CHINOOK_DB, "Customer")
        _schema = _table.schema

        table = schema.table_from_schema(":memory:", _schema)
        table.spawn()

        with self.subTest("Copy customers"):
            for _row in _table.select.fetch.itermany(50):
                table.insertmany(_row)


        with self.subTest("Update cities"):

            new_city = "Karaganda"
            table.update.set("City", new_city).where.eq("Country", "Czech Republic").then.execute()
            rows = table.select("City").where.in_("CustomerId", (6, 5)).then.fetch.all()

            for row in rows:
                self.assertEqual(new_city, row[0])


        with self.subTest("Compare all cities"):
            rows = table.select("City").where.eq("Country", "Czech Republic").then.fetch.all()
            for row in rows:
                self.assertEqual(new_city, row[0])


    def test_where_basic_equality(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        # eq
        where = table.select.where.eq("ID", 3)
        query, args = where.build()
        self.assertEqual(query, '"ID" = ?')
        self.assertEqual(args, (3,))

        # neq, gt, lt, gte, lte
        where = table.select.where.neq("temp", 2.2).gt("ID", 1).lt("temp", 5.0)
        query, args = where.build()
        self.assertIn('"temp" != ?', query)
        self.assertIn('"ID" > ?', query)
        self.assertIn('"temp" < ?', query)
        self.assertEqual(args, (2.2, 1, 5.0))

        # like
        where = table.select.where.like("name", "loc%")
        query, args = where.build()
        self.assertEqual(query, '"name" LIKE ?')
        self.assertEqual(args, ("loc%",))


    def test_where_in_and_between(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        # IN
        where = table.select.where.in_("ID", [1, 3, 5])
        query, args = where.build()
        self.assertEqual(query, '"ID" IN (?, ?, ?)')
        self.assertEqual(args, (1, 3, 5))

        # BETWEEN
        where = table.select.where.between("temp", 2.0, 6.0)
        query, args = where.build()
        self.assertEqual(query, '"temp" BETWEEN ? AND ?')
        self.assertEqual(args, (2.0, 6.0))

        with self.assertRaises(TypeError):
            table.select.where.in_("ID", "1,2,3")


    def test_where_is_null_and_inverted(self):
        table = self.empl_table
        table.insertmany(EMPLOYEES_DATA)

        # IS NULL
        where = table.select.where.is_null("position")
        query, args = where.build()
        self.assertEqual(query, '"position" IS NULL')
        self.assertEqual(args, ())

        # Inverted (NOT)
        where = table.select.where.eq("salary", 100.0).inverted()
        query, args = where.build()
        self.assertEqual(query, 'NOT ("salary" = ?)')
        self.assertEqual(args, (100.0,))


    def test_where_join(self):
        table = self.empl_table
        table.insertmany(EMPLOYEES_DATA)

        where = table.select.where.eq("salary", 100.0).eq("position", "pos0").join("OR")
        query, args = where.build()

        self.assertEqual(query, '("salary" = ? OR "position" = ?)')
        self.assertEqual(args, (100.0, "pos0"))


    def test_where_custom_and_call(self):
        table = self.coord_table

        where = table.select.where("temp > ? AND name != ?", 5.0, "loc5")
        query, args = where.build()
        self.assertEqual(query, "temp > ? AND name != ?")
        self.assertEqual(args, (5.0, "loc5"))


    def test_where_reset(self):
        table = self.coord_table
        w = table.select.where
        w.eq("ID", 1).gt("temp", 2)
        w.reset()
        query, args = w.build()
        self.assertEqual(query, "")
        self.assertEqual(args, ())


    def test_select_columns_and_first(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        # __call__
        row = table.select("ID", "name").where.eq("ID", 3).then.fetch.first()
        self.assertEqual(row, (3, "loc3"))

        # columns
        row = table.select("temp").where.eq("ID", 5).then.fetch.first()
        self.assertEqual(row, (5.5,))


    def test_select_order_by_and_limit(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        rows = table.select("ID", "temp").order_by("temp", ascending=False).limit(3).fetch.all()
        expected = [(10, 10.10), (7, 7.7), (6, 6.6)]
        self.assertEqual(rows, expected)


    def test_select_aggregate(self):
        table = self.empl_table
        table.insertmany(EMPLOYEES_DATA)

        expected_sum = sum(row[3] for row in EMPLOYEES_DATA)

        count = table.select("COUNT(*)").fetch.scalar()
        total = table.select("SUM(salary)").fetch.scalar()
        avg   = table.select("AVG(salary)").fetch.scalar()
        min_  = table.select("MIN(salary)").fetch.scalar()
        max_  = table.select("MAX(salary)").fetch.scalar()

        self.assertEqual(count, len(EMPLOYEES_DATA))
        assert isinstance(total, float)
        self.assertAlmostEqual(total, expected_sum)
        assert isinstance(avg, float)
        self.assertAlmostEqual(avg, expected_sum / len(EMPLOYEES_DATA))
        self.assertEqual(min_, 100.0)
        self.assertEqual(max_, 144.4)


    def test_where_having_resolve_names(self):
        table = self.empl_table
        table.insertmany(EMPLOYEES_DATA)

        # aggregate in `having` filters the groups, it must not be compared as the text 'COUNT(*)'
        counts   = Counter(row[4] for row in EMPLOYEES_DATA)
        expected = {(pos, n) for pos, n in counts.items() if n > 1}
        rows = table.select("position", "count(*)").group_by("position").having.gt("COUNT(*)", 1).then.fetch.all()
        self.assertEqual(set(rows), expected)

        # names are checked: a typo must raise instead of matching nothing
        for build in (
            lambda: table.select.where.eq("salry", 100.0),
            lambda: table.select.having.gt("SUM(salry)", 1),
            lambda: table.select("ID FROM Employees; --"),
            lambda: table.update.set("salry", 1.0),
        ):
            with self.subTest(build=build), self.assertRaises(exceptions.SqlEngineError):
                build()

        # misplaced aggregates are left for SQLite to reject
        with self.assertRaises(sqlite3.OperationalError):
            table.select.where.gt("COUNT(*)", 1).then.fetch.all()


    def test_select_reset(self):
        select = self.coord_table.select
        clean  = repr(select)

        select("name").group_by("name").order_by("name").limit(1)
        select.where.gt("ID", 1)
        select.having.gt("COUNT(*)", 1)
        self.assertNotEqual(repr(select), clean)

        select.reset()
        self.assertEqual(repr(select), clean)


    def test_select_repr_html(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        # HTML
        html = table.select._repr_html_()
        self.assertIsInstance(html, str)

        assert isinstance(html, str)

        self.assertIn("<table", html)

        # headers come from the query result, so aggregates and aliases are shown too
        agg_html = table.select("COUNT(*)")._repr_html_()
        assert isinstance(agg_html, str)
        self.assertIn("COUNT(*)", agg_html)
        self.assertIn(f">{len(COORDS_DATA)}<", agg_html)

        custom_html = table.query("SELECT name AS place, temp FROM Coordinates")._repr_html_()
        assert isinstance(custom_html, str)
        self.assertIn(">place<", custom_html)
        self.assertNotIn(">coords<", custom_html)

        # `select`, `where` and `fetch` render the same table, without a caption
        self.assertEqual(table.select.fetch._repr_html_(), html)
        self.assertEqual(table.select.where._repr_html_(), html)
        self.assertNotIn("<caption", html)

        # works inside a transaction as well
        with table.transaction():
            self.assertEqual(table.select._repr_html_(), html)


    def test_update_execute(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        table.update.set("temp", 99.9).where.eq("ID", 2).then.execute()
        temp = table.select("temp").where.eq("ID", 2).then.fetch.scalar()
        self.assertEqual(temp, 99.9)

        table.update.set("name", "updated").where.in_("ID", [0, 3, 5]).then.execute()
        rows = table.select("name").where.in_("ID", [0,3,5]).then.fetch.all()
        names = [row[0] for row in rows]
        self.assertEqual(names, ["updated", "updated", "updated"])


    def test_update_without_setters(self):
        with self.assertRaises(exceptions.SqlEngineError):
            self.coord_table.update.where.eq("ID", 1).then.execute()


    def test_mutations_reset(self):
        table = self.coord_table

        update = table.update("temp", 1.0).where.eq("ID", 1).then
        update.reset()
        update("name", "new").where.eq("ID", 2)
        self.assertEqual(update.build(), ('UPDATE "Coordinates" SET "name" = ? WHERE "ID" = ?;', ("new", 2)))

        # dropped clause must not turn into deletion of the whole table
        delete = table.delete.where.eq("ID", 1).then
        delete.reset()
        with self.assertRaises(exceptions.SqlEngineError):
            delete.execute()


    def test_where_repr_html(self):
        table = self.coord_table
        self.assertIn("<table", table.select.where.eq("ID", 1)._repr_html_() or "")
        self.assertIsNone(table.delete.where.eq("ID", 1)._repr_html_())


    def test_delete_execute(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)
        initial_len = len(table)

        table.delete.where.eq("ID", 7).then.execute()
        self.assertEqual(len(table), initial_len - 1)

        self.assertIsNone(table.get(7))

        # Can't delete without where
        with self.assertRaises(exceptions.SqlEngineError):
            table.delete.execute()


    def test_complex_query(self):
        table = self.empl_table
        table.insertmany(EMPLOYEES_DATA)

        rows = table.select("ID", "salary")\
            .where\
                .gt("salary", 110)\
                .lt("salary", 140)\
            .then\
                .order_by("ID")\
                .fetch.all()


        expected = [(1, 111.1), (1, 111.1), (2, 122.2), (3, 133.3)]

        self.assertEqual(rows, expected)

        # join with OR
        rows = table.select("ID", "position")\
            .where\
                .eq("position", "pos0")\
                .eq("ID", 3)\
                .join("OR")\
            .then\
                .fetch.all()

        expected_positions = [(row[0], row[1]) for row in EMPLOYEES_DATA if row[4] == "pos0" or row[0] == 3]
        self.assertEqual(len(rows), len(expected_positions))


if __name__ == "__main__":
    main()
