"""Checks what the documents say against the repository. Standard library only, and no network.

    python3 scripts/check_docs.py

Prints one line for each thing that is wrong, as file:line: what, and exits with 1 if there is one. What needs
the built server (its options, its tools and their arguments) is in cpp/tests/test_docs.py.

A heading is read where a line begins with #. GitHub also takes a line that is underlined with = or - for one, and
leaves the marks of _emphasis_ out of an anchor. This script does neither: write headings with # and without emphasis.
"""

import ast
import json
import posixpath
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).resolve().parents[1])
# Read by agents, or shown by GitHub in its own places, so nothing in the README has to lead there.
NOT_LINKED = (".claude/", ".github/", "AGENTS.md", "CLAUDE.md", "CONTRIBUTING.md", "SECURITY.md", "CODE_OF_CONDUCT.md")
# These quote the numbers of their day, and are not held to those of today.
OF_THEIR_DAY = ("docs/specs/", "docs/upstream/", "CHANGELOG.md")
REPO = "josaum/mcp-arrow"  # the one place that names the repository
# Without the files that are gone from the work tree and not yet from the index.
tracked = {name for name in subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z"], capture_output=True, text=True, check=True).stdout.split("\0") if name and (ROOT / name).is_file()}
markdown = sorted(name for name in tracked if name.endswith(".md"))
wrong: list[str] = []
missing: set[str] = set()


def ignored(path: str) -> bool:
    """A file that a build writes: git ignores it, so it need not be in the repository."""
    return subprocess.run(["git", "-C", str(ROOT), "check-ignore", "-q", "--no-index", path], capture_output=True).returncode == 0


def read(name: str) -> str:
    if name not in tracked:
        missing.add(name)  # one that this script reads by name: said once, at the end
        return ""
    return (ROOT / name).read_text(encoding="utf-8")


def lines(name: str, code: bool = True):
    """The lines of a file with their numbers. Without `code`, only those of a Markdown file that are not in a code block."""
    fenced = False
    for number, line in enumerate(read(name).split("\n"), 1):
        if not code and line.lstrip().startswith("```"):
            fenced = not fenced
        elif code or not fenced:
            yield number, line


def blocks(name: str):
    """The code blocks of a Markdown file: the line each starts at, its language and its text."""
    text = read(name)
    for found in re.finditer(r"^[ \t]*```([\w+-]*)[^\n`]*\n(.*?)^[ \t]*```", text, flags=re.M | re.S):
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
    """A file of the repository, a directory of it, or its top."""
    return path in tracked or path == "." or any(name.startswith(path.rstrip("/") + "/") for name in tracked)


# 1. Links between the documents, and the headings they point at. A link that begins with / starts at the top of the
# repository, and one to a directory leads to the documents in it, which is what GitHub shows there.
LINKS = (r"\]\(\s*<?([^)\s>]+)>?(?:\s+[\"'][^)]*)?\)", r"^\s*\[(?!\^)[^\]]+\]:\s*<?([^\s>]+)", r"(?:href|src)=[\"']([^\"']+)")
leads_to: dict[str, set[str]] = {name: set() for name in markdown}
for name in markdown:
    for number, line in lines(name, code=False):
        prose = re.sub(r"`[^`]*`", "``", line)  # what is written as code is not a link
        for target in [target for pattern in LINKS for target in re.findall(pattern, prose)]:
            if re.match(r"[a-z][a-z0-9+.-]*:", target):
                continue  # another site: not looked at here
            path, _, anchor = target.partition("#")
            to = posixpath.normpath(path.lstrip("/") if path.startswith("/") else posixpath.join(posixpath.dirname(name), path)) if path else name
            shown = to if to.endswith(".md") else posixpath.normpath(posixpath.join(to, "README.md"))  # what GitHub shows of a directory
            if not there(to):
                wrong.append(f"{name}:{number}: the link {target} leads to {to}, which is not in the repository")
            elif anchor and shown in tracked and anchor not in anchors(shown):
                wrong.append(f"{name}:{number}: {shown} has no heading for #{anchor}")
            else:
                leads_to[name].update({to} if to in leads_to else {other for other in markdown if posixpath.dirname(other) == to})

# 2. Every document can be reached from the README at the top, which is the index.
reached, queue = {"README.md"}, ["README.md"]
while queue:
    for to in leads_to.get(queue.pop(), set()) - reached:
        reached.add(to)
        queue.append(to)
wrong += [f"{name}:1: nothing leads here from README.md" for name in markdown if name not in reached and not name.startswith(NOT_LINKED)]

# 3. Files of this repository that are named by their address on GitHub: the site and the server's answers do that.
for name in sorted(tracked):
    if name.endswith((".md", ".ts", ".tsx", ".html", ".cpp", ".hpp", ".py", ".json")) and name != "package-lock.json":
        for number, line in lines(name):
            for path, anchor in re.findall(r"(?:(?:\$\{REPO\}|github\.com/" + REPO + r")/(?:blob|tree)/main/|raw\.githubusercontent\.com/" + REPO + r"/main/)([\w./-]+)(?:#([\w-]+))?", line):
                path = path.rstrip(".")
                if not there(path):
                    wrong.append(f"{name}:{number}: {path} is named as a file of this repository on main, and is not in it")
                elif anchor and path.endswith(".md") and anchor not in anchors(path):
                    wrong.append(f"{name}:{number}: {path} has no heading for #{anchor}")
            for anchor in re.findall(r"\$\{REPO\}#([\w-]+)", line):
                if anchor not in anchors("README.md"):
                    wrong.append(f"{name}:{number}: README.md has no heading for #{anchor}")

# 4. Files that are named: in backticks, and in the commands of a code block. Not where a document speaks of what is
# gone, of what it is going to add or of another project's files: the changelog, the reports for other projects, and a
# spec that is not implemented yet. Not what follows a variable or stands for a path either, as path/to/file.toml does.
PATH = r"(?<![\w./:$<{~-])((?:\.\./)*[\w.-]+(?:/[\w.-]+)+\.(?:cpp|hpp|py|ts|tsx|md|json|yml|toml|txt))\b"
NOT_OF_TODAY = ("CHANGELOG.md", "docs/upstream/reports.md")


def to_come(name: str) -> bool:
    """A spec that says what will be built: the files it names may not be there yet."""
    return name.startswith("docs/specs/") and any(re.match(r"\*\*Status:\*\*\s*(?:Draft|Accepted)\b", line) for _, line in lines(name, code=False))


for name in markdown:
    if name in NOT_OF_TODAY or to_come(name):
        continue
    spans = [(number, span) for number, line in lines(name, code=False) for span in re.findall(r"`([^`]+)`", line)]
    spans += [(number + 1 + at, line) for number, language, text in blocks(name) if language in ("bash", "sh", "shell", "console") for at, line in enumerate(text.split("\n"))]
    for number, span in spans:
        for token in re.findall(PATH, span):
            if token.startswith("path/to/"):
                continue
            places = (token, posixpath.normpath(posixpath.join(posixpath.dirname(name), token)), f"cpp/{token}", f"python/{token}")
            if not any(there(place) for place in places) and not any(ignored(place) for place in places[:2]):
                wrong.append(f"{name}:{number}: {token} is not a file of the repository")

# 5. Code blocks: JSON and Python that parse, and imports from this repository that are there.
exported = set(re.findall(r'"(\w+)"', read("python/src/mcp_arrow/__init__.py").partition("__all__")[2]))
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
                        if not (alias.name in exported if node.module == "mcp_arrow" else re.search(rf"^(?:(?:class|def|async def) {alias.name}\b|{alias.name}\s*(?::[^=\n]+)?=[^=])", source, flags=re.M)):
                            wrong.append(f"{name}:{number}: {node.module} has no {alias.name}")
        elif language == "ts":
            for names, module in re.findall(r"import\s*\{([^}]*)\}\s*from\s*'(\.[^']+)'", text):
                file = posixpath.normpath(posixpath.join(posixpath.dirname(name), module)) + ".ts"
                source = read(file) if file in tracked else ""
                for item in filter(None, (re.sub(r"^type\s+", "", part.strip()).split(" as ")[0].strip() for part in names.split(","))):
                    if not re.search(rf"export\s+(?:async\s+)?(?:function|class|const|type|interface)\s+{item}\b", source):
                        wrong.append(f"{name}:{number}: {module} exports no {item}")


# 6. Numbers are decided in one place each. What a document quotes of them, in digits, has to be the same. A version may
# be quoted in part: 21 and 21.2 are both right for 21.2.0.
def decided_in(name: str, pattern: str, count: bool = False) -> str:
    """What `pattern` finds in the file that decides a number: its first group, or how often it is there."""
    found = re.findall(pattern, read(name), flags=re.M)
    if not found:
        wrong.append(f"{name}:1: scripts/check_docs.py finds no {pattern} here any more, so what the documents say of it is not checked")
    return str(len(found)) if count and found else found[0] if found else ""


scenarios = [node.value.elts for node in ast.parse(read("cpp/tests/memory_profile.py")).body if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "SCENARIOS" and isinstance(node.value, (ast.List, ast.Tuple))]
if not scenarios:
    wrong.append("cpp/tests/memory_profile.py:1: scripts/check_docs.py finds no list SCENARIOS here any more, so what the documents say of it is not checked")
decided = {
    "the apache-arrow of package.json": decided_in("package.json", r'"apache-arrow": "[\^~]?([\d.]+)"'),
    "the MCP SDK of package.json": decided_in("package.json", r'"@modelcontextprotocol/server": "[\^~]?([\d.]+)"'),
    "the Arrow of cpp/CMakeLists.txt": decided_in("cpp/CMakeLists.txt", r"find_package\(Arrow (\d+)"),
    "the pyarrow of python/pyproject.toml": decided_in("python/pyproject.toml", r'"pyarrow==(\d+)'),
    "requires-python of python/pyproject.toml": decided_in("python/pyproject.toml", r'requires-python = ">=([\d.]+)"'),
    "node-version of the workflows": decided_in(".github/workflows/build.yml", r"node-version: (\d+)"),
    "--fail-under-line of build.yml": decided_in(".github/workflows/build.yml", r"--fail-under-line (\d+)"),
    "the tests of cpp/CMakeLists.txt": decided_in("cpp/CMakeLists.txt", r"^\s*add_test\(", count=True),
    "SCENARIOS of cpp/tests/memory_profile.py": str(len(scenarios[0])) if scenarios else "",
}
# Every workflow sets up the same Node, so that "Node 22+" in a document is said of all of them.
for workflow in sorted(name for name in tracked if name.startswith(".github/workflows/")):
    for number, line in lines(workflow):
        if (node := re.search(r"node-version: (\d+)", line)) and node.group(1) != decided["node-version of the workflows"]:
            wrong.append(f"{workflow}:{number}: sets up Node {node.group(1)}, and .github/workflows/build.yml sets up {decided['node-version of the workflows']} first")
VERSION = r"\d+(?:\.\d+)*"  # without the full stop that ends a sentence
quoted = [  # how a document says it, and which of the numbers above that is
    (rf"Arrow JS \*\*({VERSION})\*\*|(?<![A-Za-z])JS(?:%20| )({VERSION})", "the apache-arrow of package.json"),
    (rf"TypeScript SDK \*\*({VERSION})\*\*", "the MCP SDK of package.json"),
    (r"Apache(?:%20| )Arrow(?: C\+\+)?(?:-| \*\*| )(\d+)\b", "the Arrow of cpp/CMakeLists.txt"),
    (r"[Pp]y[Aa]rrow`? (\d+)\b(?![.\d]*[- ]?(?:bit|byte))", "the pyarrow of python/pyproject.toml"),
    (rf"Python(?:-| )({VERSION})(?:\+|%2B| or later)", "requires-python of python/pyproject.toml"),
    (r"Node(?:%20| )(\d+)(?:\.\d+)?(?:\+|%2B| or later)", "node-version of the workflows"),
    (r"(?:fails below|Below) (\d+)%(?! of the lines of the (?:Python )?package)", "--fail-under-line of build.yml"),
    (r"# (\d+) unit tests\b", "the tests of cpp/CMakeLists.txt"),
    (r"\b(\d+) ways to use the server\b|\bits (\d+) scenarios\b", "SCENARIOS of cpp/tests/memory_profile.py"),
]
found_by: dict[str, int] = {pattern: 0 for pattern, _ in quoted}
for name in [name for name in markdown if not name.startswith(OF_THEIR_DAY)] + ["src/ui/Landing.tsx", ".github/workflows/build.yml"]:
    for number, line in lines(name):
        for pattern, source in quoted:
            for found in re.finditer(pattern, line):
                found_by[pattern] += 1
                said = next(filter(None, found.groups()))
                if decided[source] and not f"{decided[source]}.".startswith(f"{said}."):
                    wrong.append(f"{name}:{number}: says {said} in {found.group(0)!r}, and {source} is {decided[source]}")

# A pattern that finds nothing checks nothing: the documents say it in other words now, or no longer say it.
wrong += [f"scripts/check_docs.py:1: the pattern for {source} ({pattern}) finds nothing any more, so that number is not checked" for pattern, source in quoted if not found_by[pattern]]

# 7. What cpp/ARCHITECTURE.md names in the code is there: in the server, in its tests, or in the other two packages. Not
# in scripts/, which holds this check and its tests: they name what is not there, to see that it is found.
sources = "\n".join(read(name) for name in sorted(tracked) if name.endswith((".cpp", ".hpp", ".py", ".ts", ".tsx", ".txt", ".cmake")) and not name.startswith("scripts/"))
for number, line in lines("cpp/ARCHITECTURE.md", code=False):
    for span in re.findall(r"`([^`]+)`", line):
        for word in re.findall(r"[A-Za-z_][\w:]*", span):
            if (re.search(r"[a-z][A-Z]|::", word) or re.fullmatch(r"[A-Z][a-z]+[A-Z]\w*", word)) and not re.search(rf"\b{re.escape(word.split('::')[-1])}\b", sources):
                wrong.append(f"cpp/ARCHITECTURE.md:{number}: names {word}, which is not in the code of the repository")


# 8. Copies that have to stay the same, and the one file of instructions for agents.
def measured(name: str) -> list[tuple[int, str]]:
    """The rows of the table that says how long each transport took."""
    return [(number, line) for number, line in lines(name, code=False) if re.match(r"\| `(?:shm|flight)-[\w-]+`[^|]*\| [\d.,]+ ms \|", line)]


if read("LICENSE") != read("python/LICENSE"):
    wrong.append("python/LICENSE:1: is not the LICENSE at the top")
copied = measured("README.md")
if not copied or [line for _, line in copied] != [line for _, line in measured("docs/data-plane.md")]:
    wrong.append(f"README.md:{copied[0][0] if copied else 1}: the table of what was measured does not have the rows of the one under \"Measured\" in docs/data-plane.md")
if "CLAUDE.md" in tracked and not read("CLAUDE.md").startswith("@AGENTS.md"):
    wrong.append("CLAUDE.md:1: has to begin with @AGENTS.md, or Claude Code reads it in place of AGENTS.md")

# 9. A spec says which state it is in, with one of the words that docs/specs/README.md explains, and one that is
# implemented has no box left open. The changelog has a place for what is merged and not released.
STATES = ("Draft", "Accepted", "Implemented", "Withdrawn", "Superseded")
for name in markdown:
    if name.startswith("docs/specs/") and posixpath.basename(name) != "README.md":
        status = next(((number, line) for number, line in lines(name, code=False) if line.startswith("**Status:**")), (1, ""))
        said = re.sub(r"\*\*Status:\*\*\s*([^·]*).*", r"\1", status[1]).strip()
        if said not in STATES:
            wrong.append(f"{name}:{status[0]}: needs a line that begins with **Status:** and one of {', '.join(STATES)}")
        elif said == "Superseded" and not any(to != name and to.startswith("docs/specs/") for to in leads_to[name]):
            wrong.append(f"{name}:{status[0]}: says that it is superseded, and links to no other spec")
        elif said == "Implemented":
            wrong += [f"{name}:{number}: this box is not ticked, and the spec says that it is implemented" for number, line in lines(name, code=False) if re.match(r"\s*[-*+] \[ \]", line)]
if "CHANGELOG.md" in tracked and not any(line.startswith("## [Unreleased]") for _, line in lines("CHANGELOG.md", code=False)):
    wrong.append('CHANGELOG.md:1: has no heading "## [Unreleased]" for what is merged and not released')

wrong += [f"{name}:1: is not in the repository, and scripts/check_docs.py reads it" for name in sorted(missing)]
print("\n".join(wrong) if wrong else f"{len(markdown)} Markdown files: nothing is wrong that this looks for.")
sys.exit(1 if wrong else 0)
