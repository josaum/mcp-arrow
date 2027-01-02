"""What the C++ server is tested with: the binary as a process, and real databases and stores around it.

The server is found at $ARROW_MCP_SERVER, or else at cpp/build/arrow_mcp_server. Drivers are found as the
server finds them: installed libraries, and manifests in $ADBC_DRIVER_PATH (`dbc install duckdb`, and so on).
A test whose database or driver is not there is skipped, and says which. SQLite's is needed for all of them.
Where everything is promised to be there, as in CI, ARROW_MCP_TESTS_NO_SKIPS=1 turns every skip into a
failure, so that a missing piece is seen.
"""

import contextlib
import functools
import json
import os
import queue
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.flight as flight
import pytest

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get("ARROW_MCP_SERVER") or ROOT / "cpp/build/arrow_mcp_server")
# AddressSanitizer has an allocator of its own, which keeps what was freed to find uses of it. How large the process is says
# nothing about the server then. Tests do all they do otherwise, and do not compare sizes.
SIZES_TELL = not BINARY.exists() or b"__asan_init" not in BINARY.read_bytes()
EXT = "io.github.josaum/arrow"
INPUTS = EXT + "-inputs"
MODERN = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}}
SERVER_INFO = "io.modelcontextprotocol/serverInfo"
NO_SKIPS = os.environ.get("ARROW_MCP_TESTS_NO_SKIPS") == "1"

# Everything here talks to servers on this machine. Where a proxy is set, the clients of Flight, S3 and Azure ask it for
# those as well, unless they are told not to.
for _name in ("no_proxy", "NO_PROXY", "no_grpc_proxy"):
    os.environ[_name] = ",".join(filter(None, [os.environ.get(_name) or os.environ.get("no_proxy"), "127.0.0.1", "localhost"]))


def _missing() -> str | None:
    """What none of the tests can do without."""
    if not BINARY.exists():
        return f"the server is not built: {BINARY} (cmake -S cpp -B cpp/build && cmake --build cpp/build)"
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": "select 1"}}}
    said = subprocess.run([str(BINARY)], input=json.dumps(request).encode(), capture_output=True, timeout=60).stdout.decode()
    return "no SQLite driver, which nearly every test uses (dbc install sqlite, with ADBC_DRIVER_PATH set)" if "driver on this machine" in said else None


def pytest_collection_modifyitems(config, items):
    own = [item for item in items if item.path.is_relative_to(Path(__file__).parent)]  # from the root, pytest brings the others too
    why = _missing() if own else None
    for item in own:
        if why:
            item.add_marker(pytest.mark.skip(reason=why))


def _no_skips(report):
    if NO_SKIPS and report.skipped and not hasattr(report, "wasxfail"):  # a test that is expected to fail is no skip
        why = report.longrepr[2] if isinstance(report.longrepr, tuple) else str(report.longrepr)
        report.outcome = "failed"
        report.longrepr = f"ARROW_MCP_TESTS_NO_SKIPS=1, and this would have been skipped: {why}"


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    _no_skips((yield).get_result())


@pytest.hookimpl(hookwrapper=True)
def pytest_make_collect_report(collector):
    _no_skips((yield).get_result())


@pytest.fixture
def anyio_backend():
    return "asyncio"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Raw:
    """The server as a process, spoken to one JSON line at a time."""

    def __init__(self, *args, env=None, descriptors=None, stdout=subprocess.PIPE, everything=True, cwd=None):
        self.errors = tempfile.TemporaryFile()
        limit = None if descriptors is None else lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (descriptors, descriptors))
        # A server opens only what it is told to. The tests are about everything else, so theirs opens all, unless a test says what.
        args = [str(arg) for arg in args]
        if everything and "--allow" not in args:
            args = ["--allow", "*", *args]
        self.process = subprocess.Popen(
            [str(BINARY), *args], stdin=subprocess.PIPE, stdout=stdout, stderr=self.errors, env={**os.environ, **(env or {})}, preexec_fn=limit, cwd=cwd
        )
        self.lines: queue.Queue = queue.Queue()
        self.ids = 0
        if self.process.stdout is not None:  # else the test reads the other end itself
            threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self):
        for line in self.process.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def send(self, message):
        data = message if isinstance(message, (bytes, str)) else json.dumps(message)
        self.process.stdin.write((data.encode() if isinstance(data, str) else data) + b"\n")
        self.process.stdin.flush()

    def read(self, timeout=90):
        line = self.lines.get(timeout=timeout)
        assert line is not None, "the server closed its output: " + self.stderr()
        assert line.endswith(b"\n") and b"\n" not in line[:-1] and b"\r" not in line
        message = json.loads(line)  # every line is one whole JSON document
        assert all(answer["jsonrpc"] == "2.0" for answer in (message if isinstance(message, list) else [message]))
        return message

    def post(self, method, params=None, *, modern=True, meta=None):
        """Sends a request and returns its id, without waiting for the answer."""
        self.ids += 1
        message = {"jsonrpc": "2.0", "id": self.ids, "method": method}
        params = dict(params or {})
        extra = {**(MODERN if modern else {}), **(meta or {})}
        if extra:
            params["_meta"] = extra
        if params:
            message["params"] = params
        self.send(message)
        return self.ids

    def request(self, method, params=None, *, timeout=90, **options):
        sent = self.post(method, params, **options)
        answer = self.read(timeout)
        assert answer["id"] == sent, answer
        return answer

    def result(self, method, params=None, **options):
        answer = self.request(method, params, **options)
        assert "error" not in answer, answer
        return answer["result"]

    def error(self, method, params=None, **options):
        answer = self.request(method, params, **options)
        assert "result" not in answer, answer
        return answer["error"]

    def tool(self, name, arguments, **options):
        return self.result("tools/call", {"name": name, "arguments": arguments}, **options)

    def ok(self, name, arguments, **options):
        result = self.tool(name, arguments, **options)
        assert not result.get("isError"), result["content"][0]["text"]
        return result

    def refused(self, name, arguments, **options) -> str:
        """The text of a tool call that has to fail."""
        result = self.tool(name, arguments, **options)
        assert result["isError"] is True and "structuredContent" not in result, result
        return result["content"][0]["text"]

    def silent(self, wait=0.4):
        with pytest.raises(queue.Empty):
            self.lines.get(timeout=wait)

    def close(self, timeout=45) -> int:
        if not self.process.stdin.closed:
            self.process.stdin.close()
        return self.process.wait(timeout)

    def stop(self):
        """Ends the server as a client does, by closing its input. Whatever the test was about, it has to leave then, and in good order."""
        if self.errors.closed:
            return
        ended = self.process.poll()
        try:
            code = self.close()
        except (OSError, subprocess.TimeoutExpired) as problem:
            self.process.kill()
            self.process.wait()
            code = problem
        if self.process.stdout is not None:
            self.process.stdout.close()
        said = self.stderr()
        self.errors.close()
        assert "Sanitizer" not in said and "runtime error:" not in said, said  # on a build with the sanitizers
        if ended is None:
            assert code == 0, f"the server did not leave in good order: {code}\n{said}"
        else:  # by itself, or because the test wanted it to. Any signal but the one that kills is a crash
            assert ended >= 0 or ended == -signal.SIGKILL, f"the server crashed: {ended}\n{said}"

    def stderr(self) -> str:
        self.errors.seek(0)
        return self.errors.read().decode(errors="replace")


@pytest.fixture
def start():
    """Starts servers, and stops them when the test is over."""
    started = []

    def make(*args, **options) -> Raw:
        started.append(Raw(*args, **options))
        return started[-1]

    yield make
    with contextlib.ExitStack() as all_of_them:  # also when one of them fails to
        for server in started:
            all_of_them.callback(server.stop)


@pytest.fixture
def server(start) -> Raw:
    return start()


def text_of(result) -> str:
    return result["content"][0]["text"]


@pytest.fixture(scope="session")
def drivers() -> set:
    """The ADBC drivers this machine can load, found out by asking the server for each."""
    if not BINARY.exists():
        return set()
    probe = Raw()
    found = set()
    try:
        for name, uri in {"sqlite": "sqlite://", "duckdb": "duckdb://", "postgresql": "postgresql://127.0.0.1:1/x", "mysql": "mysql://127.0.0.1:1/x", "flightsql": "flightsql://127.0.0.1:1"}.items():
            answer = probe.tool("query_database", {"uri": uri, "sql": "select 1"})
            if not answer.get("isError") or "driver on this machine" not in text_of(answer):
                found.add(name)
    finally:
        probe.stop()
    return found


@pytest.fixture
def need(drivers):
    def check(*names):
        missing = [name for name in names if name not in drivers]
        if missing:
            pytest.skip(f"no ADBC driver for {', '.join(missing)} on this machine ({'; '.join('dbc install ' + name for name in missing)})")

    return check


@pytest.fixture(scope="session")
def postgres(tmp_path_factory):
    """A PostgreSQL server of our own, on a port of its own. Yields its URI."""
    found = sorted(Path("/usr/lib/postgresql").glob("*/bin/initdb")) or ([Path(shutil.which("initdb"))] if shutil.which("initdb") else [])
    if not found:
        pytest.skip("PostgreSQL is not installed")
    tools = found[-1].parent
    home = Path(tempfile.mkdtemp(prefix="mcpa-pg-", dir="/tmp"))  # short, as a Unix socket path has to fit, and open to the user postgres
    as_user = []
    if os.geteuid() == 0:  # PostgreSQL will not run as root
        if not shutil.which("runuser"):
            pytest.skip("PostgreSQL cannot run as root")
        shutil.chown(home, "postgres")
        as_user = ["runuser", "-u", "postgres", "--"]
    port = free_port()
    data = home / "data"
    try:
        subprocess.run([*as_user, str(tools / "initdb"), "-D", str(data), "-U", "test", "--auth=trust", "-E", "UTF8"], check=True, capture_output=True)
        options = f"-p {port} -k {home} -c listen_addresses=127.0.0.1 -c fsync=off"
        subprocess.run([*as_user, str(tools / "pg_ctl"), "-D", str(data), "-o", options, "-l", str(home / "log"), "-w", "start"], check=True, capture_output=True)
    except (subprocess.CalledProcessError, OSError) as error:
        shutil.rmtree(home, ignore_errors=True)
        pytest.skip(f"PostgreSQL did not start: {getattr(error, 'stderr', error)}")
    try:
        yield f"postgresql://test@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run([*as_user, str(tools / "pg_ctl"), "-D", str(data), "-m", "immediate", "stop"], capture_output=True)
        shutil.rmtree(home, ignore_errors=True)


@pytest.fixture
def pg(postgres, need):
    """Runs SQL on the PostgreSQL server with its Python driver, so that results are checked by other code."""
    need("postgresql")
    dbapi = pytest.importorskip("adbc_driver_postgresql.dbapi")

    def run(sql: str):
        with dbapi.connect(postgres, autocommit=True) as connection, connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetch_arrow_table() if cursor.description else None

    run.uri = postgres
    return run


@pytest.fixture(scope="session")
def mysql_database():
    """A database of our own on the MySQL server that $ARROW_MCP_TEST_MYSQL names, as mysql://user:password@host:port."""
    address = os.environ.get("ARROW_MCP_TEST_MYSQL")
    if not address:
        pytest.skip("ARROW_MCP_TEST_MYSQL does not name a MySQL server (mysql://user:password@host:port)")
    pymysql = pytest.importorskip("pymysql")
    parts = urllib.parse.urlsplit(address)
    connect = functools.partial(pymysql.connect, host=parts.hostname, port=parts.port or 3306, user=parts.username, password=urllib.parse.unquote(parts.password or ""), autocommit=True)
    name = f"mcp_arrow_{os.urandom(4).hex()}"
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute(f"create database {name}")
    try:
        yield f"{address.rstrip('/')}/{name}", functools.partial(connect, database=name)
    finally:
        with connect() as connection, connection.cursor() as cursor:
            cursor.execute(f"drop database {name}")


@pytest.fixture
def mysql(mysql_database, need):
    """Runs SQL on the MySQL server with PyMySQL, so that results are checked by other code."""
    uri, connect = mysql_database
    need("mysql")

    def run(sql: str):
        with connect() as connection, connection.cursor() as cursor:
            cursor.execute(sql)
            rows = cursor.fetchall()
            return list(rows) if rows else ()

    run.uri = uri
    return run


class Warehouse(flight.FlightServerBase):
    """A Flight SQL server that answers every query with `parts` partitions of `rows` rows each, sent `chunk` rows at a time."""

    def __init__(self, parts: int, rows: int = 1000, chunk: int | None = None):
        # It answers from here on. serve() would only wait for the end, and under load, in pyarrow 27, it has returned and
        # taken the server with it: once in about 100 servers, and never in 15,000 without it.
        super().__init__("grpc://127.0.0.1:0")
        self.parts, self.rows, self.chunk, self.executions, self.fetched, self.sent = parts, rows, chunk or rows, 0, [], 0
        self.schema = pa.schema([("part", pa.int32()), ("i", pa.int64())])
        self.numbers = pa.array(range(rows), pa.int64())

    def get_flight_info(self, context, descriptor):
        if b"CommandStatementQuery" not in descriptor.command:
            return flight.FlightInfo(self.schema, descriptor, [], 0, 0)  # the driver asking what this server can do
        self.executions += 1
        return flight.FlightInfo(self.schema, descriptor, [flight.FlightEndpoint(f"part-{i}".encode(), []) for i in range(self.parts)], -1, -1)

    def do_get(self, context, ticket):
        part = int(ticket.ticket.decode().split("-")[1])
        self.fetched.append(part)
        table = pa.table({"part": pa.repeat(pa.scalar(part, pa.int32()), self.rows), "i": pc.add(self.numbers, part * self.rows)})

        def batches():
            for batch in table.to_batches(max_chunksize=self.chunk):
                self.sent += 1  # counted as the reader takes them: a reader that stops is not sent the rest
                yield batch

        return flight.GeneratorStream(self.schema, batches())

    def do_action(self, context, action):
        return []


@pytest.fixture
def warehouse(need):
    need("flightsql")
    started = []

    def make(parts: int, **shape) -> Warehouse:
        server = Warehouse(parts, **shape)
        started.append(server)
        return server

    yield make
    for server in started:
        server.shutdown()


class Gate(Warehouse):
    """A Flight SQL server that holds every query until `open` is set, and counts those it holds in `waiting`."""

    def __init__(self):
        super().__init__(1)
        self.open, self.waiting = threading.Event(), threading.Semaphore(0)
        self.query = {"name": "query_database", "arguments": {"uri": f"flightsql://127.0.0.1:{self.port}", "sql": "select 1"}}

    def do_get(self, context, ticket):
        self.waiting.release()
        self.open.wait()
        return super().do_get(context, ticket)


@pytest.fixture
def gate(need):
    """Makes queries that run for as long as the test wants them to."""
    need("flightsql")
    started = []

    def make() -> Gate:
        started.append(Gate())
        return started[-1]

    yield make
    for server in started:
        server.open.set()
        server.shutdown()


@pytest.fixture
def place():
    """An empty directory with a short name: the path of a Unix socket has to fit in 107 characters, and pytest's own are longer."""
    with tempfile.TemporaryDirectory(prefix="mcp-", dir="/tmp") as path:
        yield Path(path)


@pytest.fixture(scope="session")
def s3():
    """An S3 service in this process. Yields a function from a key to the URI Arrow reads it by."""
    moto = pytest.importorskip("moto.server")
    boto3 = pytest.importorskip("boto3")
    port = free_port()
    service = moto.ThreadedMotoServer(port=port, verbose=False)
    service.start()
    client = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", aws_access_key_id="AKIDEXAMPLE", aws_secret_access_key="sekret-key-value", region_name="us-east-1")
    client.create_bucket(Bucket="lake")
    import pyarrow.fs

    def uri(key: str) -> str:
        return f"s3://AKIDEXAMPLE:sekret-key-value@lake/{key}?scheme=http&endpoint_override=127.0.0.1:{port}&region=us-east-1"

    uri.files = pyarrow.fs.S3FileSystem(access_key="AKIDEXAMPLE", secret_key="sekret-key-value", endpoint_override=f"127.0.0.1:{port}", scheme="http", region="us-east-1")
    uri.client = client  # for what Arrow's filesystem has no word for, as the class of storage of an object
    try:
        yield uri
    finally:
        service.stop()


@pytest.fixture(scope="session")
def azure(tmp_path_factory):
    """Azure Blob Storage as Azurite emulates it. Yields a function from a path to a URI with a read-only SAS token."""
    binary = os.environ.get("AZURITE_BLOB") or shutil.which("azurite-blob")
    if not binary:
        pytest.skip("Azurite is not installed (npm install -g azurite)")
    blob = pytest.importorskip("azure.storage.blob")
    import datetime

    import pyarrow.fs

    account, port = "devstoreaccount1", free_port()
    key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="  # Azurite's published development key
    service = subprocess.Popen(
        [binary, "--blobHost", "127.0.0.1", "--blobPort", str(port), "--location", str(tmp_path_factory.mktemp("azurite")), "--silent", "--skipApiVersionCheck"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(100):
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(0.1)
        else:
            pytest.skip("Azurite did not start")
        authority = f"127.0.0.1:{port}"
        files = pyarrow.fs.AzureFileSystem(account, account_key=key, blob_storage_authority=authority, dfs_storage_authority=authority, blob_storage_scheme="http", dfs_storage_scheme="http")
        files.create_dir("lake")
        expires = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
        token = blob.generate_account_sas(account, key, blob.ResourceTypes(service=True, container=True, object=True), blob.AccountSasPermissions(read=True, list=True), expires)

        def uri(path: str, scheme: str = "abfs") -> str:
            return f"{scheme}://{account}@{authority}/lake/{path}?enable_tls=false&{token}"

        uri.files, uri.token = files, token
        yield uri
    finally:
        service.kill()
        service.wait()


sys.path.insert(0, str(ROOT / "python/tests"))  # for every_type, the table with one column of each Arrow type
