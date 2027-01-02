"""The hook .githooks/pre-push, in a repository of its own and with a stand-in for uvx that writes down how it ran."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STAND_IN = """#!/bin/sh
echo "$@" >> "$RAN"
env | grep '^GIT_DIR=\\|^GIT_INDEX_FILE=\\|^GIT_WORK_TREE=' >> "$RAN"
exit "$RESULT"
"""


class PrePush(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.top = Path(directory.name)
        self.ran = self.top / "ran"
        (self.top / "bin").mkdir()
        (self.top / "bin/uvx").write_text(STAND_IN, encoding="utf-8")
        (self.top / "bin/uvx").chmod(0o755)
        self.env = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
        self.env |= {"PATH": f"{self.top / 'bin'}{os.pathsep}{os.environ['PATH']}", "RAN": str(self.ran), "RESULT": "0", "GIT_CONFIG_GLOBAL": os.devnull}
        self.git("init", "-q", "--bare", "there", at=self.top)
        self.git("init", "-q", "-b", "main", "here", at=self.top)
        for name, value in (("user.name", "t"), ("user.email", "t@example.com"), ("core.hooksPath", str(ROOT / ".githooks"))):
            self.git("config", name, value)
        (self.top / "here/file").write_text("one\n", encoding="utf-8")
        self.git("add", "file")
        self.git("commit", "-q", "-m", "one")
        # A worktree, because that is where git names the repository to its hooks by GIT_DIR.
        self.git("worktree", "add", "-q", "-b", "topic", "../beside")

    def git(self, *arguments, at=None, check=True):
        return subprocess.run(["git", *arguments], cwd=at or self.top / "here", env=self.env, capture_output=True, text=True, check=check)

    def push(self, *arguments):
        return self.git("push", "../there", *arguments, at=self.top / "beside", check=False)

    def test_a_push_runs_every_check_and_hides_the_repository_from_them(self):
        pushed = self.push("topic")
        self.assertEqual(pushed.returncode, 0, pushed.stderr)
        self.assertRegex(self.ran.read_text(encoding="utf-8"), r"\Apre-commit@[0-9.]+ run --all-files\n\Z")
        self.assertNotIn("not committed", pushed.stderr)

    def test_a_check_that_fails_stops_the_push(self):
        self.env["RESULT"] = "1"
        self.assertNotEqual(self.push("topic").returncode, 0)
        self.assertEqual(self.git("for-each-ref", at=self.top / "there").stdout, "")

    def test_what_is_not_committed_is_said(self):
        (self.top / "beside/file").write_text("two\n", encoding="utf-8")
        self.assertIn("not committed", self.push("topic").stderr)

    def test_deleting_a_branch_checks_nothing(self):
        self.push("topic")
        self.ran.unlink()
        self.assertEqual(self.push("--delete", "topic").returncode, 0)
        self.assertFalse(self.ran.exists())

    def test_it_runs_the_version_that_ci_runs(self):
        hook, workflow = ((ROOT / name).read_text(encoding="utf-8") for name in (".githooks/pre-push", ".github/workflows/build.yml"))
        version = hook.split("pre-commit@")[1].split()[0]
        self.assertIn(f"pipx run pre-commit=={version} run --all-files", workflow)


if __name__ == "__main__":
    unittest.main()
