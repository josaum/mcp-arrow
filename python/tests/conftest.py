"""Where everything is promised to be there, as in CI, ARROW_MCP_TESTS_NO_SKIPS=1 turns every skip into a failure, so
that a missing piece is seen: the tests with TypeScript are skipped when node_modules is not there. It is the same
switch as in cpp/tests/conftest.py. On macOS and Windows some tests are skipped for good reason, so it is not set there.
"""

import os
import sys
from pathlib import Path

import pytest

NO_SKIPS = os.environ.get("ARROW_MCP_TESTS_NO_SKIPS") == "1"
OF_THE_SERVER = Path(__file__).resolve().parents[2] / "cpp/tests/conftest.py"


def pytest_configure(config):
    """The tests of the C++ server import their conftest by its name, and pytest gives that name to the conftest it
    loaded last. Nothing imports this one, so in a run that has both the name goes back to theirs."""
    for plugin in config.pluginmanager.get_plugins():
        if Path(getattr(plugin, "__file__", None) or "").resolve() == OF_THE_SERVER:
            sys.modules["conftest"] = plugin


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
