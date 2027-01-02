"""The check of the documents, checked: what it has to let through, and what it has to find.

    python3 -m unittest discover -s scripts

Each test changes a copy of the repository and runs scripts/check_docs.py on it. A check that every pull request has to
pass must not refuse an ordinary sentence, so most of these are sentences that it once refused.
"""

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = "# Spec: kept\n\n**Status:** {} · **Component:** `cpp/` · **Opened:** 2027-01-02\n\n{}\n"


class CheckDocs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.mkdtemp()
        cls.copy = Path(cls.directory) / "repository"
        tracked = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z"], capture_output=True, text=True, check=True).stdout.split("\0")
        for name in filter(None, tracked):
            if (ROOT / name).is_file():
                (cls.copy / name).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / name, cls.copy / name)
        subprocess.run(["git", "-C", str(cls.copy), "init", "-q"], check=True)
        cls.git("add", "-A")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.directory, ignore_errors=True)

    @classmethod
    def git(cls, *arguments):
        subprocess.run(["git", "-C", str(cls.copy), *arguments], check=True, capture_output=True)

    def setUp(self):
        self.before: dict[str, str | None] = {}

    def tearDown(self):
        for name, text in self.before.items():
            if text is None:
                (self.copy / name).unlink()
            else:
                (self.copy / name).write_text(text, encoding="utf-8")
        self.git("add", "-A")

    def write(self, name: str, text: str):
        path = self.copy / name
        self.before.setdefault(name, path.read_text(encoding="utf-8") if path.exists() else None)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def append(self, name: str, text: str):
        self.write(name, (self.copy / name).read_text(encoding="utf-8") + "\n" + text + "\n")

    def replace(self, name: str, old: str, new: str):
        text = (self.copy / name).read_text(encoding="utf-8")
        self.assertIn(old, text, f"{name} no longer has what this test changes")
        self.write(name, text.replace(old, new, 1))

    def check(self) -> str:
        self.git("add", "-A")
        ran = subprocess.run([sys.executable, str(ROOT / "scripts/check_docs.py"), str(self.copy)], capture_output=True, text=True)
        self.assertIn(ran.returncode, (0, 1), ran.stderr)
        return ran.stdout if ran.returncode else ""

    def passes(self):
        self.assertEqual(self.check(), "")

    def finds(self, *said: str):
        found = self.check()
        for each in said:
            self.assertIn(each, found)

    def test_the_repository_as_it_is(self):
        self.passes()

    # ---------------------------------------------------------------------------------- what it has to let through

    def test_sentences_with_numbers_that_are_about_something_else(self):
        self.append("README.md", "The browser code is built against Arrow JS 21.")
        self.append("README.md", "The examples were run with NodeJS 22 on Linux.")
        self.append("cpp/README.md", "The first 3 scenarios of the benchmark start DuckDB.")
        self.append("cpp/README.md", "When the free memory of the machine falls below 10%, the oldest handles go.")
        self.append("python/README.md", "Large strings use PyArrow 64-bit offsets.")
        self.passes()

    def test_a_footnote(self):
        self.append("README.md", "Handles are leases.[^1]\n\n[^1]: They end when nobody extends them.")
        self.passes()

    def test_files_that_are_gone_to_come_or_somebody_elses(self):
        self.replace("CHANGELOG.md", "## [Unreleased]\n", "## [Unreleased]\n\n- Removed `examples/old_client.py`, which `examples/read_capture.py` replaces.\n")
        self.append("docs/upstream/reports.md", "The cast is in `python/pyarrow/tests/test_array.py` of Arrow.")
        self.write("docs/specs/kept.md", SPEC.format("Draft", "*Shown by:* `cpp/tests/test_kept.py`, which this work adds."))
        self.append("docs/specs/README.md", "[kept.md](kept.md) is a draft.")
        self.passes()

    def test_what_stands_for_a_path(self):
        self.append("cpp/README.md", "Pass `--profile path/to/profile.toml` to name a profile. The manifest is `$ADBC_DRIVER_PATH/duckdb.toml`.")
        self.append("cpp/README.md", "```\n  --config FILE   Default arrow-mcp/server.toml.\n```")
        self.passes()

    def test_a_spec_that_another_replaces(self):
        self.write("docs/specs/kept.md", SPEC.format("Superseded", "[memory-limits.md](memory-limits.md) replaces this."))
        self.append("docs/specs/README.md", "[kept.md](kept.md) is superseded.")
        self.passes()

    def test_imports_as_the_compilers_take_them(self):
        self.append("README.md", "```ts\nimport { ArrowTransport, type ByteChannel } from './src/arrow/transport';\nimport { ArrowTransport as Transport } from './src/arrow/transport';\n```")
        self.append("python/README.md", "```python\nfrom mcp_arrow.envelope import EXT, check_envelope\n```")
        self.passes()

    def test_the_architecture_names_code_outside_the_server(self):
        self.append("cpp/ARCHITECTURE.md", "`DataPlane` of the Python package reads the same envelope, and `TestLedger` in the unit tests holds the count.")
        self.passes()

    # ------------------------------------------------------------------------------------------ what it has to find

    def test_a_heading_that_is_gone(self):
        self.replace("SECURITY.md", "#before-you-give-it-to-a-model", "#no-such-heading")
        self.append("README.md", "See [building](cpp/#no-such-heading-either).")
        self.finds("SECURITY.md", "cpp/README.md has no heading for #no-such-heading", "cpp/README.md has no heading for #no-such-heading-either")

    def test_a_file_that_is_not_there(self):
        self.append("README.md", "The client is `examples/no_such_client.py`.")
        self.write("docs/specs/kept.md", SPEC.format("Implemented", "*Shown by:* `cpp/tests/test_no_such.py`."))
        self.append("docs/specs/README.md", "[kept.md](kept.md) is implemented.")
        self.finds("README.md", "examples/no_such_client.py is not a file of the repository", "cpp/tests/test_no_such.py is not a file of the repository")

    def test_numbers_that_the_code_decides(self):
        self.append("README.md", "It is built against Arrow JS 22.")
        self.replace("cpp/README.md", "its 27 scenarios", "its 26 scenarios")
        self.finds("says 22 in 'JS 22'", "says 26 in 'its 26 scenarios'")

    def test_the_coverage_that_ci_asks_for(self):
        self.replace(".github/workflows/build.yml", "--fail-under-line 95", "--fail-under-line 96")
        found = self.check()
        self.assertIn("cpp/README.md", found)
        self.assertIn(".github/workflows/build.yml", found)  # the comment beside it says the old number too

    def test_one_job_with_another_node(self):
        text = (self.copy / ".github/workflows/build.yml").read_text(encoding="utf-8")
        at = text.rindex("node-version: 22")
        self.write(".github/workflows/build.yml", text[:at] + "node-version: 24" + text[at + len("node-version: 22"):])
        self.finds("sets up Node 24")

    def test_a_spec_that_says_superseded_and_not_by_what(self):
        self.write("docs/specs/kept.md", SPEC.format("Superseded", "Another one replaces this."))
        self.append("docs/specs/README.md", "[kept.md](kept.md) is superseded.")
        self.finds("says that it is superseded, and links to no other spec")

    def test_names_and_imports_that_are_not_in_the_code(self):
        self.append("cpp/ARCHITECTURE.md", "`NoSuchCollector` keeps the rows.")
        self.append("python/README.md", "```python\nfrom mcp_arrow.envelope import no_such_function\n```")
        self.append("README.md", "```ts\nimport { NoSuchTransport } from './src/arrow/transport';\n```")
        self.finds("names NoSuchCollector", "mcp_arrow.envelope has no no_such_function", "./src/arrow/transport exports no NoSuchTransport")


if __name__ == "__main__":
    unittest.main()
