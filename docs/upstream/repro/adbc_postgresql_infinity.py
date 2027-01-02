"""Prints raw values below zero for 'infinity' while the ADBC PostgreSQL driver overflows on it (driver 1.13.0, PostgreSQL 16).

    ADBC_DRIVER_PATH=<drivers> python docs/upstream/repro/adbc_postgresql_infinity.py

Needs adbc-driver-manager and pyarrow, the driver where `dbc install postgresql` puts it, and PostgreSQL's own programs
(initdb, pg_ctl): it starts a server of its own on a free port and removes it again. When the fault is gone, the first four
lines have an error, a null, or the largest value of their type, and no date of 290,000 years ago.
"""

import glob
import os
import shutil
import socket
import subprocess
import tempfile
from pathlib import Path

from adbc_driver_manager import dbapi

QUESTIONS = (
    "select 'infinity'::timestamptz as t",
    "select '-infinity'::timestamp as t",
    "select 'infinity'::date as d",
    "select '294276-12-31'::timestamp as t",
    "select '2024-05-01'::timestamp as t",
)

found = sorted(Path("/usr/lib/postgresql").glob("*/bin/initdb"))
tools = found[-1].parent if found else Path(shutil.which("initdb") or "initdb").parent
as_user = []
if os.geteuid() == 0:  # PostgreSQL will not run as root. Under /tmp, so that the user postgres can get there
    home = Path(tempfile.mkdtemp(prefix="pg-infinity-", dir="/tmp"))
    shutil.chown(home, "postgres")
    as_user = ["runuser", "-u", "postgres", "--"]
else:
    home = Path(tempfile.mkdtemp(prefix="pg-infinity-"))
with socket.socket() as listener:
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]


def run(*command):
    subprocess.run([*as_user, *map(str, command)], check=True, capture_output=True)


try:
    run(tools / "initdb", "-D", home / "data", "-U", "test", "--auth=trust", "-E", "UTF8")
    run(tools / "pg_ctl", "-D", home / "data", "-o", f"-p {port} -k {home} -c listen_addresses=127.0.0.1 -c fsync=off", "-l", home / "log", "-w", "start")
    try:
        driver = glob.glob(os.environ["ADBC_DRIVER_PATH"] + "/postgresql*/*.so")[0]
        print("driver:", os.path.basename(os.path.dirname(driver)))
        with dbapi.connect(driver=driver, db_kwargs={"uri": f"postgresql://test@127.0.0.1:{port}/postgres"}) as connection, connection.cursor() as cursor:
            for sql in QUESTIONS:
                cursor.execute(sql)
                table = cursor.fetch_arrow_table()
                kind = table.schema.field(0).type
                raw = table.column(0).cast("int64" if str(kind).startswith("timestamp") else "int32")[0].as_py()
                print(f"{sql:48} -> {kind}  raw={raw}")
    finally:
        run(tools / "pg_ctl", "-D", home / "data", "-m", "immediate", "stop")
finally:
    shutil.rmtree(home, ignore_errors=True)
