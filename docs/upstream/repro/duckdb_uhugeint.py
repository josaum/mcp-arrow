"""Prints a negative number for 2^127 while DuckDB's ADBC driver hands out a UHUGEINT as a signed decimal128(38, 0) (DuckDB 2.0.1).

    ADBC_DRIVER_PATH=<drivers> python docs/upstream/repro/duckdb_uhugeint.py

Needs adbc-driver-manager and pyarrow, and DuckDB's driver where `dbc install duckdb` puts it. When the fault is gone, the
second and third lines have an error, or the number that was asked for in a type that holds it.
"""

import glob
import os

from adbc_driver_manager import dbapi

driver = glob.glob(os.environ["ADBC_DRIVER_PATH"] + "/duckdb*/*.so")[0]
print("driver:", os.path.basename(os.path.dirname(driver)))
with dbapi.connect(driver=driver, entrypoint="duckdb_adbc_init") as connection, connection.cursor() as cursor:
    for number in (2**127 - 1, 2**127, 2**128 - 1):
        try:
            cursor.execute(f"select {number}::uhugeint as v")
            table = cursor.fetch_arrow_table()
            print(f"{number}::uhugeint -> {table.schema.field(0).type} {table.column(0)[0].as_py()}")
        except dbapi.Error as error:
            print(f"{number}::uhugeint -> {error}")
