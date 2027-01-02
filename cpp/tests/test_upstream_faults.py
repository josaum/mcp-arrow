"""Faults of Arrow C++ 27 that this repository works around, each shown as it is today.

A test here fails on the day its fault is gone from the Arrow that PyArrow brings, which is what each script runs with: the
script that a report to Arrow would have. That is not the library that the server is linked to. Both are Arrow 27 as long
as python/pyproject.toml and cpp/CMakeLists.txt name the same version, but PyArrow takes a 27.0.1 by itself and the server
is built with 27.0.0 until the workflow says otherwise. So a workaround in the server is taken out only when the server's
Arrow has the fix too, and then the test, the script and the row in docs/upstream/README.md go with it.
"""

import resource
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "docs/upstream/repro"


def no_core():
    """For a process that is expected to end badly: it leaves no core file."""
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def run(script: str, *arguments: str) -> subprocess.CompletedProcess:
    """A script in a process of its own. How it ended is for the test to judge."""
    return subprocess.run([sys.executable, str(SCRIPTS / script), *arguments], check=False, capture_output=True, text=True, timeout=120, preexec_fn=no_core)


def test_list_view_cast_writes_one_offset_too_few():
    """Worked around by ListViewToList (cpp/include/adbc_ingest.hpp) and _plain_list (python/src/mcp_arrow/codec.py)."""
    ended = run("arrow_list_view_cast.py")
    assert "offsets buffer bytes: 16 needed: 20" in ended.stdout and "validate: Offsets buffer size" in ended.stdout, (ended.stdout, ended.stderr)


def test_dictionaries_of_different_extension_types_compare_equal():
    """Worked around by SameType (cpp/include/adbc_ingest.hpp)."""
    ended = run("arrow_dictionary_equality.py")
    assert "a.equals(b): True  a == b: True" in ended.stdout and "without extension values: False" in ended.stdout, (ended.stdout, ended.stderr)


@pytest.mark.parametrize("how", ["file", "stream"])
def test_nbytes_ends_the_process_at_a_union_without_rows(how):
    """Worked around by ReferencedBytes (cpp/include/result_limits.hpp) and byte_size (python/src/mcp_arrow/codec.py)."""
    ended = run("arrow_union_nbytes.py", "sparse", how)
    assert "union rows: 0" in ended.stdout, (ended.stdout, ended.stderr)  # it got as far as the table
    assert ended.returncode < 0 and "nbytes:" not in ended.stdout, (ended.returncode, ended.stdout, ended.stderr)  # and a signal ended it there
