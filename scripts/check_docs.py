#!/usr/bin/env python3
"""Checks what the documents say against the repository. Standard library only.

    python3 scripts/check_docs.py

Prints one line for each thing that is wrong, as file:line: what, and exits with 1 if there is one. What needs
the built server (its options, its tools and their arguments) is in cpp/tests/test_docs.py.
"""

import ast
import json
import posixpath
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).resolve().parents[1])
# Read by agents only, so nothing for people has to lead there.
NOT_LINKED = (".claude/", "AGENTS.md", "CLAUDE.md")
tracked = set(filter(None, subprocess.run(["git", "-C", str(ROOT), "ls-files"], capture_output=True, text=True, check=True).stdout.split("\n")))
markdown = sorted(name for name in tracked if name.endswith(".md"))
wrong: list[str] = []


def read(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


def lines(name: str, code: bool = True):
    """The lines of a file with their numbers. Without `code`, only those of a Markdown file that are not in a code block."""
    fenced = False
    for number, line in enumerate(read(name).split("\n"), 1):
        if not code and line.startswith("```"):
            fenced = not fenced
        elif code or not fenced:
            yield number, line


def blocks(name: str):
    """The code blocks of a Markdown file: the line each starts at, its language and its text."""
    text = read(name)
    for found in re.finditer(r"^```([\w+-]*)\n(.*?)^```", text, flags=re.M | re.S):
        yield text[: found.start()].count("\n") + 1, found.group(1), found.group(2)


def anchors(name: str) -> set[str]:
    """The anchors that GitHub gives the headings of a file."""
    seen: dict[str, int] = {}
    out = set()
    for _, line in lines(name, code=False):
        if heading := re.match(r"#{1,6}\s+(.*?)\s*$", line):
            text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading.group(1)).replace("`", "").lower()
            slug = re.sub(r"[^\w\- ]", "", text).replace(" ", "-")
            out.add(f"{slug}-{seen[slug]}" if slug in seen else slug)
            seen[slug] = seen.get(slug, 0) + 1
    return out


def there(path: str) -> bool:
    return path in tracked or any(name.startswith(path.rstrip("/") + "/") for name in tracked)


# 1. Links between the documents, and the headings they point at.
leads_to: dict[str, set[str]] = {name: set() for name in markdown}
for name in markdown:
    for number, line in lines(name, code=False):
        for target in re.findall(r"\]\(([^)\s]+)\)", line):
            if re.match(r"[a-z][a-z0-9+.-]*:", target):
                continue  # another site: not looked at here
            path, _, anchor = target.partition("#")
            to = posixpath.normpath(posixpath.join(posixpath.dirname(name), path)) if path else name
            if not there(to):
                wrong.append(f"{name}:{number}: the link {target} leads to {to}, which is not in the repository")
            elif anchor and to.endswith(".md") and anchor not in anchors(to):
                wrong.append(f"{name}:{number}: {to} has no heading for #{anchor}")
            elif to in leads_to:
                leads_to[name].add(to)

# 2. Every document can be reached from the README at the top, which is the index.
reached, queue = {"README.md"}, ["README.md"]
while queue:
    for to in leads_to[queue.pop()] - reached:
        reached.add(to)
        queue.append(to)
wrong += [f"{name}:1: nothing leads here from README.md" for name in markdown if name not in reached and not name.startswith(NOT_LINKED)]

# 3. Files of this repository that are named by their address on GitHub: the site and the server's answers do that.
for name in sorted(tracked):
    if name.endswith((".md", ".ts", ".tsx", ".html", ".cpp", ".hpp", ".py", ".json")) and name != "package-lock.json":
        for number, line in lines(name):
            for path in re.findall(r"(?:/(?:blob|tree)/main/|raw\.githubusercontent\.com/[\w-]+/[\w-]+/main/)([\w./-]+)", line):
                if not there(path.rstrip(".")):
                    wrong.append(f"{name}:{number}: {path} is named as a file of this repository on main, and is not in it")
            for anchor in re.findall(r"\$\{REPO\}#([\w-]+)", line):
                if anchor not in anchors("README.md"):
                    wrong.append(f"{name}:{number}: README.md has no heading for #{anchor}")

# 4. Files that are named: in backticks, and in the commands of a code block.
PATH = r"(?<![\w./:-])((?:\.\./)*[\w.-]+(?:/[\w.-]+)+\.(?:cpp|hpp|py|ts|tsx|md|json|yml|toml|txt))\b"
for name in markdown:
    spans = [(number, span) for number, line in lines(name, code=False) for span in re.findall(r"`([^`]+)`", line)]
    spans += [(number + 1 + at, line) for number, language, text in blocks(name) if language in ("bash", "") for at, line in enumerate(text.split("\n"))]
    for number, span in spans:
        for token in re.findall(PATH, span):
            places = (token, posixpath.normpath(posixpath.join(posixpath.dirname(name), token)), f"cpp/{token}", f"python/{token}")
            if not any(there(place) for place in places):
                wrong.append(f"{name}:{number}: {token} is not a file of the repository")

# 5. Code blocks: JSON and Python that parse, and imports from this repository that are there.
exported = set(re.findall(r'"(\w+)"', read("python/src/mcp_arrow/__init__.py").split("__all__", 1)[1]))
for name in markdown:
    for number, language, text in blocks(name):
        if language == "json":
            try:
                json.loads(text)
            except ValueError as error:
                wrong.append(f"{name}:{number}: the JSON does not parse: {error}")
        elif language == "python":
            try:
                tree = compile(text, name, "exec", flags=ast.PyCF_ONLY_AST | ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
            except SyntaxError as error:
                wrong.append(f"{name}:{number + (error.lineno or 0)}: the Python does not parse: {error.msg}")
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "mcp_arrow":
                    file = f"python/src/{node.module.replace('.', '/')}.py"
                    source = read(file) if node.module != "mcp_arrow" and file in tracked else ""
                    for alias in node.names:
                        if not (alias.name in exported if node.module == "mcp_arrow" else re.search(rf"^(?:class|def|async def) {alias.name}\b", source, flags=re.M)):
                            wrong.append(f"{name}:{number}: {node.module} has no {alias.name}")
        elif language == "ts":
            for names, module in re.findall(r"import\s*\{([^}]*)\}\s*from\s*'(\.[^']+)'", text):
                file = posixpath.normpath(posixpath.join(posixpath.dirname(name), module)) + ".ts"
                source = read(file) if file in tracked else ""
                for item in filter(None, (part.strip() for part in names.split(","))):
                    if not re.search(rf"export\s+(?:async\s+)?(?:function|class|const|type|interface)\s+{item}\b", source):
                        wrong.append(f"{name}:{number}: {module} exports no {item}")

# 6. Numbers are decided in one place each. What a document quotes of them, in digits, has to be the same. A version may
# be quoted in part: 21 and 21.2 are both right for 21.2.0.
package, pyproject, cmake, build = json.loads(read("package.json")), read("python/pyproject.toml"), read("cpp/CMakeLists.txt"), read(".github/workflows/build.yml")
profile = ast.parse(read("cpp/tests/memory_profile.py"))
decided = {
    "the apache-arrow of package.json": package["dependencies"]["apache-arrow"].lstrip("^~"),
    "the MCP SDK of package.json": package["dependencies"]["@modelcontextprotocol/server"].lstrip("^~"),
    "the Arrow of cpp/CMakeLists.txt": re.search(r"find_package\(Arrow (\d+)", cmake).group(1),
    "the pyarrow of python/pyproject.toml": re.search(r'"pyarrow==(\d+)', pyproject).group(1),
    "requires-python of python/pyproject.toml": re.search(r'requires-python = ">=([\d.]+)"', pyproject).group(1),
    "node-version of build.yml": re.search(r"node-version: (\d+)", build).group(1),
    "--fail-under-line of build.yml": re.search(r"--fail-under-line (\d+)", build).group(1),
    "the tests of cpp/CMakeLists.txt": str(len(re.findall(r"^\s*add_test\(", cmake, flags=re.M))),
    "SCENARIOS of cpp/tests/memory_profile.py": str(next(len(node.value.elts) for node in profile.body if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "SCENARIOS")),
}
quoted = [  # how a document says it, and which of the numbers above that is
    (r"Arrow JS \*\*([\d.]+)\*\*|JS(?:%20| )([\d.]+)", "the apache-arrow of package.json"),
    (r"TypeScript SDK \*\*([\d.]+)\*\*", "the MCP SDK of package.json"),
    (r"Apache(?:%20| )Arrow(?: C\+\+)?(?:-| \*\*| )(\d+)\b", "the Arrow of cpp/CMakeLists.txt"),
    (r"[Pp]y[Aa]rrow`? (\d+)\b", "the pyarrow of python/pyproject.toml"),
    (r"Python(?:-| )([\d.]+)(?:\+|%2B| or later)", "requires-python of python/pyproject.toml"),
    (r"Node(?:%20| )(\d+)(?:\+|%2B)", "node-version of build.yml"),
    (r"below (\d+)%", "--fail-under-line of build.yml"),
    (r"# (\d+) unit tests\b", "the tests of cpp/CMakeLists.txt"),
    (r"\b(\d+) (?:ways to use the server|scenarios)\b", "SCENARIOS of cpp/tests/memory_profile.py"),
]
for name in markdown + ["src/ui/Landing.tsx", ".github/workflows/build.yml"]:
    for number, line in lines(name):
        for pattern, source in quoted:
            for found in re.finditer(pattern, line):
                said = next(filter(None, found.groups()))
                if not f"{decided[source]}.".startswith(f"{said}."):
                    wrong.append(f"{name}:{number}: says {said} in {found.group(0)!r}, and {source} is {decided[source]}")

# 7. Copies that have to stay the same, and the one file of instructions for agents.
if read("LICENSE") != read("python/LICENSE"):
    wrong.append("python/LICENSE:1: is not the LICENSE at the top")
if "CLAUDE.md" in tracked and not read("CLAUDE.md").startswith("@AGENTS.md"):
    wrong.append("CLAUDE.md:1: has to begin with @AGENTS.md, or Claude Code reads it in place of AGENTS.md")

print("\n".join(wrong) if wrong else f"{len(markdown)} Markdown files: nothing is wrong that this looks for.")
sys.exit(1 if wrong else 0)
