""" Shared setup for all test modules """
import atexit
import logging
import os
import sys
import unittest
import warnings
from typing import Any

from .tables import Coordinates, Employees
from .utils import CHINOOK_URL, download_file, format_logging

TEST_DIR   = "temp/"
CHINOOK_DB = "temp/chinook.db"
TEST_DB    = "temp/test.db"
TEST_CSV   = "temp/test.csv"
LOG_LVL    = os.getenv("LOG_LEVEL", "CRITICAL").upper()


format_logging(LOG_LVL)
logging.getLogger("sqlengine").setLevel(LOG_LVL)

logger = logging.getLogger(__name__)


def ensure_chinook() -> None:
    """ Downloads chinook database if it's not in the test directory yet """
    os.makedirs(TEST_DIR, exist_ok=True)

    if not os.path.exists(CHINOOK_DB):
        logger.info(f"Downloading {CHINOOK_DB}")
        download_file(CHINOOK_URL, CHINOOK_DB)


def remove_test_dir() -> None:
    if os.path.exists(CHINOOK_DB):
        os.remove(CHINOOK_DB)

    if os.path.exists(TEST_DIR):
        try:
            os.rmdir(TEST_DIR)
        except OSError as e:
            warnings.warn(f"Can't remove {TEST_DIR}: {e!r}")


def main() -> None:
    """ `unittest.main` with `--teardown-all` flag, that removes the test directory at exit """
    if "--teardown-all" in sys.argv:
        sys.argv.remove("--teardown-all")
        atexit.register(remove_test_dir)

    unittest.main()


class TableTestCase(unittest.TestCase):
    """ Provides empty `coord_table` and `empl_table` in one database file for each test """

    coord_cls = Coordinates
    empl_cls  = Employees

    @classmethod
    def setUpClass(cls) -> None:
        os.makedirs(TEST_DIR, exist_ok=True)
        cls.coord_table = cls.coord_cls(TEST_DB)
        cls.empl_table  = cls.empl_cls(TEST_DB)


    @classmethod
    def tearDownClass(cls) -> None:
        cls.coord_table.connection.close()
        cls.empl_table.connection.close()

        for path in (TEST_DB, TEST_CSV):
            if os.path.exists(path):
                os.remove(path)


    def setUp(self) -> None:
        self.coord_table.drop(True).spawn()
        self.empl_table.drop(True).spawn()


    def tearDown(self) -> None:
        self.assertFalse(self.coord_table.in_transaction())
        self.assertFalse(self.empl_table.in_transaction())
