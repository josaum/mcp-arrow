"""What a repository has of Lean 4, as Arrow tables: its declarations, and which of them uses which.

Two things are read. The source, which says the kind of a declaration, its statement and whether `sorry` stands in it:
that needs no build. And the `.ilean` files that Lean writes beside the compiled modules, which have the exact name of
each declaration and every place where a name is used, as Lean's own elaborator resolved it. A file that was never built,
or was changed since, has its names from the source and no uses.

The source is not parsed: Lean's syntax can be extended by the code itself, so only Lean can. Comments and strings are
taken out, and then the commands that begin a declaration, a namespace or a section are looked for at the start of a line.
"""

import bisect
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa

DECLARATIONS = pa.schema([
    ("name", pa.string()), ("kind", pa.string()), ("module", pa.string()), ("path", pa.string()), ("line", pa.int64()), ("end_line", pa.int64()),
    ("statement", pa.string()), ("doc", pa.string()), ("private", pa.bool_()), ("has_sorry", pa.bool_()), ("built", pa.bool_())])
USES = pa.schema([
    ("name", pa.string()), ("uses", pa.string()), ("module", pa.string()), ("uses_module", pa.string()), ("path", pa.string()), ("line", pa.int64())])

STATEMENT_CHARS = 2000
SKIPPED = {"node_modules", "target", "build", "__pycache__"}  # and every directory whose name begins with a dot

_QUIET = re.compile(r'--[^\n]*|/-|r(#*)".*?"\1|"(?:\\.|[^"\\])*"|' + r"'(?:\\(?:x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|.)|[^'\\\n])'", re.DOTALL)
_COMMENT = re.compile(r"/-|-/")
_PART = r"(?:«[^»\n]*»|[^\W\d][\w'!?₀-₉ₐ-ₜᵢ-ᵪ]*|\d+)"
_NAME = rf"{_PART}(?:\.{_PART})*"
_MODIFIER = r"(?:private|protected|public|noncomputable|partial|unsafe|nonrec|scoped|local|meta|irreducible_def)"
_COMMAND = re.compile(rf"""^[ \t]*(?P<opens>mutual[ \t]+(?=\S))?   # the block and its first definition on one line
    (?:(?:open|variable|universe|set_option|omit|include|attribute)\b[^\n]*?\bin[ \t]+)*   # `open Foo in theorem ...`
    (?:@\[[^\]]*\]\s*)*(?:{_MODIFIER}\s+|@\[[^\]]*\]\s*)*
    (?:(?P<kind>theorem|lemma|def|abbrev|structure|class\s+inductive|class\s+abbrev|class|inductive|coinductive|instance|axiom|opaque)|(?P<bare>example|mutual)|(?P<scope>namespace|section|end))
    (?![\w'.!?])(?:[ \t]*\n?[ \t]*\(priority[^)]*\))?[ \t]*
    # A name can stand on the line after `theorem`. After `section` that is the next command, and `mutual` has no name.
    (?(bare)|(?(scope)(?P<of>{_NAME})?|(?:\n[ \t]+)?(?P<name>{_NAME})?))""", re.MULTILINE | re.VERBOSE)
# What ends the declaration before it: any other command at the very start of a line.
_NEXT = re.compile(r"^(?:#|@\[|/-|[a-z]\w*)", re.MULTILINE)
_BODY = re.compile(r"[(\[{⟨⦃]|[)\]}⟩⦄]|:=|\bwhere\b|\bderiving\b|^[ \t]*\|", re.MULTILINE)
_SORRY = re.compile(r"(?<![\w.'«])(?:sorry|sorryAx|admit)(?![\w'»])")
_PRIVATE = re.compile(r"^_private\.(?:.+?)\.0\.(.+)$")


def without_comments(text: str) -> str:
    """The same text, as long and with the same lines, and with blanks for comments and strings."""
    out, at = [], 0
    while (found := _QUIET.search(text, at)) is not None:
        end = found.end()
        if found[0] == "/-":  # comments stand in comments
            depth = 1
            while depth and (edge := _COMMENT.search(text, end)) is not None:
                depth += 1 if edge[0] == "/-" else -1
                end = edge.end()
            if depth:
                end = len(text)
        out += [text[at:found.start()], re.sub(r"[^\n]", " ", text[found.start():end])]
        at = end
    return "".join([*out, text[at:]])


def plain_name(name: str) -> tuple[str, bool]:
    """A name as the source has it, and whether it is private: Lean keeps a private one under the name of its module."""
    private = _PRIVATE.match(name)
    return (private[1], True) if private else (name, False)


@dataclass
class Declaration:
    name: str
    kind: str
    line: int  # from 1, where the keyword stands
    end_line: int
    statement: str
    doc: str | None
    private: bool
    has_sorry: bool


def _statement(text: str, quiet: str, start: int, end: int) -> str:
    """From the keyword to where the body begins."""
    depth = 0
    for edge in _BODY.finditer(quiet, start, end):
        if edge[0] in "([{⟨⦃":
            depth += 1
        elif edge[0] in ")]}⟩⦄":
            depth -= 1
        elif depth <= 0:
            end = edge.start()
            break
    said = text[start:end].strip()
    return said if len(said) <= STATEMENT_CHARS else said[:STATEMENT_CHARS] + " ..."


def declarations(text: str) -> list[Declaration]:
    """What a file of Lean declares, in its order."""
    text = text.replace("\r\n", "\n")
    quiet = without_comments(text)
    lines = [0, *(found.end() for found in re.finditer("\n", text))]
    line_of = lambda at: bisect.bisect_right(lines, at)  # noqa: E731
    commands = list(_COMMAND.finditer(quiet))
    scopes: list[str] = []  # a namespace by its name, and "" for a section or a mutual block
    found = []
    for n, command in enumerate(commands):
        group = command.lastgroup if command.lastgroup in ("kind", "bare", "scope") else "kind" if command["kind"] else "scope"
        kind, name = re.sub(r"\s+", " ", command[group]), command["name"] or command["of"]
        scopes += [""] * bool(command["opens"])
        if kind == "namespace":
            scopes += re.findall(_PART, name or "")
            continue
        if kind in ("section", "mutual"):
            scopes += [""] * max(1, len(re.findall(_PART, name or "")) if kind == "section" else 1)
            continue
        if kind == "end":
            closed = len(re.findall(_PART, name or "")) or 1
            del scopes[max(0, len(scopes) - closed):]
            continue
        start = command.start(group)
        end = commands[n + 1].start() if n + 1 < len(commands) else len(text)
        following = _NEXT.search(quiet, command.end(group), end)
        if following is not None:
            end = following.start()
        space = ".".join(scope for scope in scopes if scope)
        if name is None:
            full = f"{space}." * bool(space) + f"_{kind.replace(' ', '_')}_{line_of(start)}"  # Lean makes a name for it, which only Lean knows
        elif name.startswith("_root_."):
            full = name[len("_root_."):]
        else:
            full = f"{space}.{name}" if space else name
        full = re.sub("[«»]", "", full)  # Lean writes them only where its syntax needs them, and not in its files
        before = text[:command.start()].rstrip()
        doc = None
        if before.endswith("-/"):
            opened = before.rfind("/--")
            if opened >= 0 and "-/" not in before[opened:-2]:
                doc = before[opened + 3:-2].strip()
        found.append(Declaration(full, kind, line_of(start), line_of(max(start, start + len(quiet[start:end].rstrip()) - 1)), _statement(text, quiet, start, end), doc,
                                 re.search(r"\bprivate\b", quiet[command.start():start]) is not None, _SORRY.search(quiet, start, end) is not None))
    return found


@dataclass
class Built:
    """What an .ilean file says of its module."""
    module: str
    places: list[tuple[str, int, int]] = field(default_factory=list)  # name, first and last line, from 1
    uses: list[tuple[str, str, str, int]] = field(default_factory=list)  # who, what, the module of that, line


def read_ilean(data: bytes) -> Built:
    said = json.loads(data)
    built = Built(said["module"])
    for name, place in (said.get("decls") or {}).items():
        built.places.append((name, place[0] + 1, place[2] + 1))
    for key, where in said["references"].items():
        if not key.startswith("{"):
            continue  # the form of Lean before 4.9
        constant = json.loads(key).get("c")
        if constant is None:
            continue  # a local variable
        for use in where["usages"]:
            if len(use) > 4 and isinstance(use[4], str):
                built.uses.append((use[4], constant["n"], constant["m"], use[0] + 1))
    return built


@dataclass
class Read:
    """What the repository has now, and how much of it Lean has built."""
    declarations: pa.Table
    uses: pa.Table
    files: int = 0
    built: int = 0
    modules: dict[str, Path] = field(default_factory=dict)  # those with a build as new as their source: the compiled file
    libraries: list[Path] = field(default_factory=list)  # where compiled modules are, of this repository and what it depends on


class Lean:
    """Reads the Lean of one repository, and of that only what changed since it was last asked."""

    def __init__(self, repo: Path):
        self.repo = repo
        self._files: dict[Path, tuple[tuple, object]] = {}

    def _once(self, path: Path, read):
        there = path.stat()
        stamp = (there.st_mtime_ns, there.st_size, there.st_ino)
        if path not in self._files or self._files[path][0] != stamp:
            self._files[path] = (stamp, read(path.read_bytes()))
        return self._files[path][1]

    def read(self) -> Read:
        sources, packages, libraries = [], [], []
        for directory, names, files in os.walk(self.repo):
            if ".lake" in names:
                packages.append(Path(directory))
            names[:] = [name for name in names if not name.startswith(".") and name not in SKIPPED]
            sources += [Path(directory, file) for file in files if file.endswith(".lean")]
        known, by_file = set(sources), {}
        for source in sources:
            by_file.setdefault(source.name, []).append(source)
        ileans: dict[Path, tuple[Built, Path]] = {}  # by the source that they are of
        for package in packages:
            library = package / ".lake/build/lib"
            library = library / "lean" if (library / "lean").is_dir() else library
            libraries += [library, *sorted(package.glob(".lake/packages/*/.lake/build/lib/lean"))]
            for file in library.rglob("*.ilean"):
                built = self._once(file, read_ilean)
                end = file.relative_to(library).with_suffix(".lean")
                # A library can keep its sources in a directory of its own, which only its lakefile names.
                source = next((source for source in (package / end, package / "src" / end) if source in known), None) or next(
                    (source for source in by_file.get(end.name, ()) if source.is_relative_to(package) and source.parts[-len(end.parts):] == end.parts), None)
                if source is not None:
                    ileans[source] = (built, file)
        rows: list[tuple] = []
        uses: list[tuple] = []
        modules = {}
        current = 0
        for source in sorted(sources):
            path = source.relative_to(self.repo).as_posix()
            found = self._once(source, lambda data: declarations(data.decode("utf-8-sig", "replace")))
            built, file = ileans.get(source, (None, None))
            module = built.module if built else ".".join(Path(path).with_suffix("").parts)
            fresh = built is not None and file.stat().st_mtime_ns >= source.stat().st_mtime_ns
            exact = {}
            if fresh:
                current += 1
                modules[module] = file.with_suffix(".olean")
                by_line = {each.line: each for each in found}
                for name, first, last in built.places:
                    line = next((line for line in range(first, last + 1) if line in by_line), None)
                    if line is not None and line not in exact:
                        exact[line] = name
                    else:  # a `where` or `let rec` inside another, or what a macro made
                        plain, private = plain_name(name)
                        rows.append((plain, "other", module, path, first, last, None, None, private, False, True))
                uses += [(plain_name(who)[0], plain_name(what)[0], module, of, path, line) for who, what, of, line in built.uses]
            for each in found:
                name, private = plain_name(exact.get(each.line, each.name))
                rows.append((name, each.kind, module, path, each.line, each.end_line, each.statement, each.doc, each.private or private, each.has_sorry, fresh))
        gone = set(self._files) - set(sources) - {file for _, file in ileans.values()}
        for file in gone:
            del self._files[file]
        table = lambda rows, schema: pa.Table.from_arrays([pa.array([row[i] for row in rows], f.type) for i, f in enumerate(schema)], schema=schema)  # noqa: E731
        return Read(table(rows, DECLARATIONS), table(uses, USES), len(sources), current, modules, [library for library in libraries if library.is_dir()])
