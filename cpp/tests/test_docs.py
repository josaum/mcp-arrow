"""What cpp/README.md and cpp/TOOLS.md say of the server, against what the server says of itself.

scripts/check_docs.py checks what can be checked without the server.
"""

import json
import re
import subprocess

from conftest import BINARY, MODERN, ROOT
from tools_reference import reference

README = (ROOT / "cpp/README.md").read_text(encoding="utf-8")


def section(title: str) -> str:
    return README.split(f"\n## {title}\n", 1)[1].split("\n## ", 1)[0]


def test_the_options_in_the_readme_are_the_usage_text():
    usage = subprocess.run([str(BINARY), "--help"], capture_output=True, text=True, timeout=20).stdout
    printed = usage[usage.index("\n  --") + 1:].rstrip("\n")
    written = re.search(r"^```\w*\n(.*?)^```", section("Options"), flags=re.M | re.S).group(1).rstrip("\n")
    assert written == printed, 'The block under "Options" in cpp/README.md is not what --help prints from its first option on. Paste that again.'


def test_the_readme_lists_the_tools_that_the_server_has():
    asked = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {"_meta": MODERN}}) + "\n"
    tools = json.loads(subprocess.run([str(BINARY)], input=asked, capture_output=True, text=True, timeout=60).stdout)["result"]["tools"]
    listed = re.findall(r"^\| `(\w+)` \|", section("Tools").split("\n### ", 1)[0], flags=re.M)  # the table before the first tool's own part
    assert listed == [tool["name"] for tool in tools], 'The table under "Tools" in cpp/README.md does not have the tools of tools/list, in their order.'


def test_the_reference_of_the_tools_is_what_the_server_says():
    written = (ROOT / "cpp/TOOLS.md").read_text(encoding="utf-8")
    assert written == reference(BINARY), "cpp/TOOLS.md is not what the server says now. Write it again: python3 cpp/tests/tools_reference.py cpp/TOOLS.md"
