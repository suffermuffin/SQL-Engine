""" Connection, fetch, utils and methods shared by bare and typed tables """
import logging
import os
import sqlite3
import unittest

from src.base import (
    CHINOOK_DB,
    LOG_LVL,
    TEST_CSV,
    TEST_DB,
    TEST_DIR,
    TableTestCase,
    ensure_chinook,
    main,
)
from src.tables import (
    COORDS_DATA,
    EMPLOYEES_DATA,
    CoordinatesTyped,
    EmployeesTyped,
    Point,
)

from sqlengine import exceptions, schema
from sqlengine._db.connection import ConnectionManager
from sqlengine.utils import shared_transaction, to_csv, to_dicts, to_dicts_stream
from sqlengine.utils.connection import copy_table_to_mem


class TestConnection(unittest.TestCase):

    def setUp(self) -> None:
        os.makedirs(TEST_DIR, exist_ok=True)
        self.addCleanup(os.remove, TEST_DB)

        self.manager = ConnectionManager(TEST_DB)
        self.addCleanup(self.manager.close)
        self.manager.execute("CREATE TABLE T (x INTEGER)")


    def count(self, manager=None) -> int:
        return (manager or self.manager).fetchone("SELECT COUNT(*) FROM T")[0] # type: ignore[index]


    def test_execute_commits(self):
        self.manager.execute("INSERT INTO T VALUES (?)", 1)
        self.manager.executemany("INSERT INTO T VALUES (?)", [(2,), (3,)])

        other = ConnectionManager(TEST_DB)
        self.addCleanup(other.close)
        self.assertEqual(self.count(other), 3)


    def test_executemany_is_atomic(self):
        self.manager.execute("CREATE UNIQUE INDEX idx ON T (x)")

        with self.assertRaises(sqlite3.IntegrityError):
            self.manager.executemany("INSERT INTO T VALUES (?)", [(1,), (2,), (1,)])

        self.assertEqual(self.count(), 0)


    def test_fetch(self):
        self.manager.executemany("INSERT INTO T VALUES (?)", [(1,), (2,), (3,)])
        query = "SELECT x FROM T WHERE x > ? ORDER BY x"

        self.assertEqual(self.manager.fetchone(query, 1), (2,))
        self.assertIsNone(self.manager.fetchone(query, 3))
        self.assertEqual(self.manager.fetchmany(query, 0, size=2), [(1,), (2,)])
        self.assertEqual(self.manager.fetchall(query, 0), [(1,), (2,), (3,)])


    def test_transaction_is_isolated(self):
        with self.manager.transaction() as tx:
            self.assertTrue(tx.in_transaction())
            self.assertFalse(self.manager.in_transaction())

            tx.execute("INSERT INTO T VALUES (1)")
            self.assertEqual(self.count(tx), 1)
            self.assertEqual(self.count(), 0)

        self.assertEqual(self.count(), 1)


    def test_transaction_rollback_note(self):
        with self.assertRaises(ValueError) as ctx:
            with self.manager.transaction() as tx:
                tx.execute("INSERT INTO T VALUES (1)")
                raise ValueError

        self.assertIn("was rolled back", ctx.exception.__notes__[0])
        self.assertEqual(self.count(), 0)


    def test_transaction_close(self):
        with self.manager.transaction() as tx:
            with self.assertRaises(exceptions.TransactionError):
                tx.close()

        # connection is closed after the block
        with self.assertRaises(sqlite3.ProgrammingError):
            tx.execute("SELECT 1")


    def test_autocommit_param(self):
        with self.assertRaises(exceptions.SqlEngineError):
            ConnectionManager(TEST_DB, autocommit=True)


    def test_memory_databases_are_separate(self):
        first, second = ConnectionManager(":memory:"), ConnectionManager(":memory:")
        self.addCleanup(first.close)
        self.addCleanup(second.close)

        first.execute("CREATE TABLE T (x INTEGER)")

        with first.transaction() as tx:
            tx.execute("INSERT INTO T VALUES (1)")

        self.assertEqual(self.count(first), 1)

        with self.assertRaises(sqlite3.OperationalError):
            self.count(second)


class TestTableMethods(TableTestCase):
    """ `BasicMixin` methods on bare tables """

    def test_spawn_drop_exists(self):
        table = self.coord_table
        self.assertTrue(table.exists())

        with self.assertRaises(exceptions.SqlEngineError):
            table.drop()
        self.assertTrue(table.exists())

        table.drop(True)
        self.assertFalse(table.exists())

        table.spawn().insertmany(COORDS_DATA)
        table.spawn() # does not recreate existing table
        self.assertEqual(len(table), len(COORDS_DATA))


    def test_create_param(self):
        self.assertFalse(self.coord_cls(":memory:", create=False).exists())
        self.assertTrue(self.coord_cls(":memory:").exists())


    def test_attributes(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        self.assertEqual(table.tablename, "Coordinates")
        self.assertEqual(table.colnames, ("ID", "name", "coords", "temp"))
        self.assertEqual(table.sqltypes, ("INTEGER NOT NULL", "TEXT", "POINT NOT NULL", "REAL NOT NULL"))
        self.assertEqual(table.primary, ("ID", ))
        self.assertEqual(self.empl_table.primary, ("ID", "name"))
        self.assertEqual(table.shape, (4, len(COORDS_DATA)))
        self.assertEqual(table.schema, {
            "tablename": table.tablename,
            "columns"  : table.colnames,
            "sqltypes" : table.sqltypes,
            "primary"  : table.primary,
        })


    def test_insert(self):
        table = self.coord_table

        table.insert(0, "a", Point(0, 0), 0.5)
        table.insert(1, temp=1.5, COORDS=Point(1, 1)) # type: ignore[TODO]

        self.assertEqual(table.select.fetch.all(), [
            (0, "a",  Point(0, 0), 0.5),
            (1, None, Point(1, 1), 1.5),
        ])

        with self.assertRaises(exceptions.SqlEngineError):
            table.insert(2, coords=Point(2, 2), temperature=1.0) # type: ignore[TODO]

        with self.assertRaises(sqlite3.IntegrityError):
            table.insert(0, "a", Point(0, 0), 0.5)


    def test_upsert(self):
        table = self.coord_table

        table.upsert(0, "a", Point(0, 0), 0.5)
        table.upsert(0, "b", Point(1, 1), 1.5)
        self.assertEqual(table.select.fetch.all(), [(0, "b", Point(1, 1), 1.5)])

        # composite primary key
        table = self.empl_table
        table.upsert(0, "a", None, 1.0, "pos")
        table.upsert(0, "b", None, 1.0, "pos")
        table.upsert(0, "a", None, 2.0, "pos")
        self.assertEqual(
            table.query("SELECT name, salary FROM MyDB ORDER BY name").all(),
            [("a", 2.0), ("b", 1.0)]
        )


    def test_get(self):
        coords, empl = self.coord_table, self.empl_table
        coords.insertmany(COORDS_DATA)
        empl.insertmany(EMPLOYEES_DATA)

        for row in COORDS_DATA:
            self.assertEqual(coords.get(row[0]), row)

        # composite primary key
        for row in EMPLOYEES_DATA:
            self.assertEqual(empl.get(row[0], row[1]), row)

        self.assertIsNone(coords.get(100))
        self.assertIsNone(empl.get(0, "unknown"))


    def test_get_errors(self):
        for table, key in (
            (self.coord_table, ()),
            (self.coord_table, (0, "loc0")),
            (self.empl_table,  (0, )),
        ):
            with self.subTest(key=key), self.assertRaises(exceptions.TableIndexError):
                table.get(*key)


    def test_transaction_nesting(self):

        with self.assertRaises(exceptions.NestedTransactionError):
            with self.coord_table.transaction():
                with self.coord_table.transaction():
                    pass

        with self.assertRaises(exceptions.NestedTransactionError):
            with self.coord_table.transaction():
                with shared_transaction(self.coord_table, self.empl_table):
                    pass

        with self.assertRaises(exceptions.NestedTransactionError):
            with shared_transaction(self.coord_table, self.empl_table):
                with self.coord_table.transaction():
                    pass


    def test_shared_transaction(self):

        table_mem = self.coord_cls(":memory:")
        table_cor = self.coord_table
        table_emp = self.empl_table

        with shared_transaction(table_cor, table_emp):
            table_mem.spawn()

            table_cor.insertmany(COORDS_DATA)
            table_emp.insertmany(EMPLOYEES_DATA)

            with table_mem.transaction():
                for row in table_cor.select:
                    table_mem.insert(*row)

            self.assertEqual(table_cor.shape, table_mem.shape)


    def test_shared_transaction_commit(self):

        step_1_shapes = (self.coord_table.shape, self.empl_table.shape)

        with shared_transaction(self.coord_table, self.empl_table):
            self.coord_table.insertmany(COORDS_DATA)
            self.empl_table.insertmany(EMPLOYEES_DATA)
            step_2_shapes = (self.coord_table.shape, self.empl_table.shape)

        self.assertEqual(step_2_shapes, (self.coord_table.shape, self.empl_table.shape))
        self.assertNotEqual(step_1_shapes, step_2_shapes)


    def test_transaction_commit_coord(self):

        step_1_coord_shape = self.coord_table.shape

        with self.coord_table.transaction():
            self.coord_table.insertmany(COORDS_DATA)
            step_2_coord_shape = self.coord_table.shape

        self.assertEqual(step_2_coord_shape, self.coord_table.shape)
        self.assertNotEqual(step_1_coord_shape, step_2_coord_shape)


    def test_transaction_commit_empl(self):

        step_1_empl_shape = self.empl_table.shape

        with self.empl_table.transaction():
            self.empl_table.insertmany(EMPLOYEES_DATA)
            step_2_empl_shape = self.empl_table.shape

        self.assertEqual(step_2_empl_shape, self.empl_table.shape)
        self.assertNotEqual(step_1_empl_shape, step_2_empl_shape)


    def test_shared_transaction_rollback(self):


        coords_data_1, coords_data_2 = COORDS_DATA[:len(COORDS_DATA)//2], COORDS_DATA[len(COORDS_DATA)//2:]
        employees_data_1, employees_data_2 = EMPLOYEES_DATA[:len(EMPLOYEES_DATA)//2], EMPLOYEES_DATA[len(EMPLOYEES_DATA)//2:]

        self.coord_table.insertmany(coords_data_1)
        self.empl_table.insertmany(employees_data_1)

        step_1_shapes = (self.coord_table.shape, self.empl_table.shape)

        try:
            with shared_transaction(self.coord_table, self.empl_table):
                self.coord_table.insertmany(coords_data_2)
                self.empl_table.insertmany(employees_data_2)
                raise ValueError
        except ValueError:
            pass

        self.assertEqual(step_1_shapes, (self.coord_table.shape, self.empl_table.shape))

        with shared_transaction(self.coord_table, self.empl_table):
            self.coord_table.insertmany(coords_data_2)
            self.empl_table.insertmany(employees_data_2)
            step_2_shapes = (self.coord_table.shape, self.empl_table.shape)

        self.assertEqual(step_2_shapes, (self.coord_table.shape, self.empl_table.shape))


    def test_transaction_rollback_coords(self):

        coords_data_1, coords_data_2 = COORDS_DATA[:len(COORDS_DATA)//2], COORDS_DATA[len(COORDS_DATA)//2:]
        self.coord_table.insertmany(coords_data_1)
        step_1_shape = self.coord_table.shape

        try:
            with self.coord_table.transaction():
                self.coord_table.insertmany(coords_data_2)
                raise ValueError
        except ValueError:
            pass

        self.assertEqual(step_1_shape, self.coord_table.shape)


    def test_transaction_rollback_empl(self):

        employees_data_1, employees_data_2 = EMPLOYEES_DATA[:len(EMPLOYEES_DATA)//2], EMPLOYEES_DATA[len(EMPLOYEES_DATA)//2:]

        self.empl_table.insertmany(employees_data_1)
        step_1_shape = self.empl_table.shape

        try:
            with self.empl_table.transaction():
                self.empl_table.insertmany(employees_data_2)
                raise ValueError
        except ValueError:
            pass

        self.assertEqual(step_1_shape, self.empl_table.shape)


    def test_shared_transaction_edge_case(self):

        with self.assertRaises(exceptions.TransactionError):
            with shared_transaction(self.coord_table, self.empl_table):
                self.coord_table.connection.close()


    def test_transaction_manual_commit(self):

        with self.coord_table.transaction(autocommit=False):
            self.coord_table.insertmany(COORDS_DATA)

        self.assertEqual(len(self.coord_table), 0)

        with self.coord_table.transaction(autocommit=False) as tx:
            self.coord_table.insertmany(COORDS_DATA)
            tx.commit()

        self.assertEqual(len(self.coord_table), len(COORDS_DATA))


    def test_shared_transaction_manual_commit(self):

        with shared_transaction(self.coord_table, self.empl_table, autocommit=False):
            self.coord_table.insertmany(COORDS_DATA)
            self.empl_table.insertmany(EMPLOYEES_DATA)

        self.assertEqual(len(self.coord_table), 0)
        self.assertEqual(len(self.empl_table), 0)

        with shared_transaction(self.coord_table, self.empl_table, autocommit=False) as tx:
            self.coord_table.insertmany(COORDS_DATA)
            self.empl_table.insertmany(EMPLOYEES_DATA)
            tx.commit()

        self.assertEqual(len(self.coord_table), len(COORDS_DATA))
        self.assertEqual(len(self.empl_table), len(EMPLOYEES_DATA))


    def test_shared_transaction_with_one_table(self):

        table = self.coord_table

        with shared_transaction(table):

            table.insertmany(COORDS_DATA)

            for idx, *_, temp in table.select:
                assert isinstance(temp, float)
                table.execute("UPDATE Coordinates SET temp = ? WHERE ID = ?", temp*2, idx)

        self.assertEqual(len(table), len(COORDS_DATA))


    def test_custom_query(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        # Completely custom query
        rows = table.query("SELECT name, temp FROM Coordinates WHERE ID > ?", 5).all()
        expected = [(name, temp) for id_, name, _, temp in COORDS_DATA if id_ > 5]
        self.assertEqual(rows, expected)


    def test_memory_utils(self):
        table = self.coord_cls(":memory:")
        table.insertmany(COORDS_DATA)

        with shared_transaction(table):
            self.assertEqual(len(table), len(COORDS_DATA))
            table.execute("DELETE FROM Coordinates WHERE ID = ?", 0)

        self.assertEqual(len(table), len(COORDS_DATA) - 1)

        copy = copy_table_to_mem(table)
        self.assertEqual(copy.select.fetch.all(), table.select.fetch.all())


    def test_repr_html_missing_table(self):
        table = self.coord_cls(":memory:").drop(True)
        self.assertIsNone(table._repr_html_())

    def test_conversions(self):

        table = self.coord_table

        def validate_indicies(data : list[tuple], path : str):
            with open(path, 'r') as f:
                for i, line in enumerate(f.readlines()):
                    row = tuple(line.strip().split(','))
                    if i == 0:
                        self.assertEqual(row, table.colnames)
                        continue
                    self.assertEqual(data[i-1][0], int(row[0]))


        _half = len(COORDS_DATA)//2
        data_1, data_2  = COORDS_DATA[_half:], COORDS_DATA[:_half]

        with table.transaction(autocommit=False) as tx:

            with self.subTest("Csv One Shot"):
                table.insertmany(data_1)
                to_csv(table, TEST_CSV)

                validate_indicies(data_1, TEST_CSV)

            tx.rollback()

            with self.subTest("Strean Csv"):
                table.insertmany(data_2)
                to_csv(table, TEST_CSV, stream_batch_size=2)

                validate_indicies(data_2, TEST_CSV)

            tx.rollback()

            with self.subTest("Dict One Shot"):
                table.insertmany(data_1)
                dicts = to_dicts(table)

                self.assertEqual(len(dicts), len(data_1))

                for dict_, data in zip(dicts, data_1):
                    self.assertEqual(table.colnames, tuple(dict_.keys()))
                    self.assertEqual(data, tuple(dict_.values()))

            tx.rollback()

            with self.subTest("Dict Stream"):

                batch_size = 2
                table.insertmany(data_2)

                assert len(table) == len(data_2)

                result : list[dict] = []

                for batch in to_dicts_stream(table, batch_size):
                    result.extend(batch)

                for dict_, data in zip(result, data_2):
                    self.assertEqual(table.colnames, tuple(dict_.keys()))
                    self.assertEqual(data, tuple(dict_.values()))


class TestTableMethodsTyped(TestTableMethods):
    """ The same methods on typed tables """

    coord_cls = CoordinatesTyped # type: ignore[assignment]
    empl_cls  = EmployeesTyped # type: ignore[assignment]


class TestFetch(TableTestCase):

    def test_fetch_one(self):
        table = self.coord_table

        # no rows: `one` raises, `first` returns None
        with self.assertRaises(exceptions.TableIndexError):
            table.select.fetch.one()
        self.assertIsNone(table.select.fetch.first())

        table.insertmany(COORDS_DATA)

        # exactly one match
        row = table.select("ID", "name").where.eq("ID", 3).then.fetch.one()
        self.assertEqual(row, (3, "loc3"))

        # several matches: returns the first one in query order
        row = table.select("ID").where.eq("name", "loc0").then.order_by("ID", ascending=False).fetch.one()
        self.assertEqual(row, (2,))

        # no match
        with self.assertRaises(exceptions.TableIndexError):
            table.select.where.eq("ID", 999).then.fetch.one()


    def test_fetch_sole(self):
        table = self.coord_table

        # no rows
        with self.assertRaises(exceptions.TableIndexError):
            table.select.fetch.sole()

        table.insertmany(COORDS_DATA)

        # exactly one match
        row = table.select("ID", "name").where.eq("ID", 3).then.fetch.sole()
        self.assertEqual(row, (3, "loc3"))

        # several matches ("loc0" is used by IDs 0 and 2)
        with self.assertRaises(exceptions.TableIndexError):
            table.select.where.eq("name", "loc0").then.fetch.sole()

        # no match
        with self.assertRaises(exceptions.TableIndexError):
            table.select.where.eq("ID", 999).then.fetch.sole()

        # inside a transaction
        with table.transaction():
            row = table.select("ID").where.eq("ID", 5).then.fetch.sole()
            self.assertEqual(row, (5,))

            with self.assertRaises(exceptions.TableIndexError):
                table.select.where.eq("name", "loc0").then.fetch.sole()


    def test_fetch_scalar(self):
        table = self.coord_table

        # no rows
        self.assertIsNone(table.select("temp").fetch.scalar())
        self.assertEqual(table.select("temp").fetch.scalar(default=-1.0), -1.0)
        self.assertEqual(table.select("temp").fetch.scalar(-1.0), -1.0)

        table.insertmany(COORDS_DATA)
        table.insert(11, None, Point(11, 11), 11.11)

        # first column of the first row
        self.assertEqual(table.select("name", "temp").where.eq("ID", 3).then.fetch.scalar(), "loc3")
        self.assertEqual(table.select("temp").order_by("temp", ascending=False).fetch.scalar(), 11.11)

        # NULL value is replaced by default, same as a missing row
        self.assertIsNone(table.select("name").where.eq("ID", 11).then.fetch.scalar())
        self.assertEqual(table.select("name").where.eq("ID", 11).then.fetch.scalar(default="n/a"), "n/a")

        # falsy values are kept as is (ID 0 has temp 0.0)
        self.assertEqual(table.select("temp").where.eq("ID", 0).then.fetch.scalar(default=-1.0), 0.0)


    def test_fetch_many_and_iter(self):
        table = self.coord_table
        table.insertmany(COORDS_DATA)

        # many
        rows = table.select.limit(5).fetch.many(3)
        self.assertEqual(len(rows), 3)

        # itermany
        with table.transaction():
            batches = list(table.select.fetch.itermany(2))

            self.assertEqual(len(batches), 5)

            all_rows = [row for batch in batches for row in batch]
            self.assertEqual(len(all_rows), len(COORDS_DATA))

        # iter, `for row in fetch` and `for row in select` give the same rows
        expected_ids = [row[0] for row in COORDS_DATA if row[0] > 2]

        with table.transaction():
            fetch = table.select.where.gt("ID", 2).then.fetch

            self.assertEqual([row[0] for row in fetch.iter()], expected_ids)
            self.assertEqual([row[0] for row in fetch], expected_ids)
            self.assertEqual([row[0] for row in table.select.where.gt("ID", 2).then], expected_ids)


        with table.transaction(), self.assertRaises(ValueError):
            table.select.fetch.itermany(0)


class TestSchema(unittest.TestCase):

    @classmethod
    def setUpClass(cls) -> None:
        ensure_chinook()


    def test_schema(self):

        chinook_tables = schema.table_from_database(CHINOOK_DB)
        schemas        = schema.get_database_schemas(CHINOOK_DB)
        names          = schema.get_database_tablenames(CHINOOK_DB)

        self.assertEqual(len(chinook_tables), len(names))
        self.assertEqual(len(chinook_tables), len(schemas))

        for table, sch in zip(chinook_tables, schemas):
            self.assertEqual(table.schema, sch, msg=f"table `{table.tablename}` schema: {table.schema} != {sch}")


    def test_big_operations(self):
        source = max(schema.table_from_database(CHINOOK_DB), key=len)
        copy = schema.table_from_schema(":memory:", source.schema)

        logger = logging.getLogger("sqlengine")
        logger.setLevel("CRITICAL")
        try:
            with copy.transaction():
                copy.spawn()
                for batch in source.select("*").fetch.itermany(1000):
                    copy.insertmany(batch)
        finally:
            logger.setLevel(LOG_LVL)

        self.assertEqual(source.shape, copy.shape)


if __name__ == "__main__":
    main()
