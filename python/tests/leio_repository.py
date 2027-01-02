"""A repository for leio-code to index, of which everything is known that the tests ask for."""

import json
import os
import subprocess
from pathlib import Path

FILES, EACH = 60, 20  # Rust files, and functions in each
SECTIONS = 150


def write_repository(root: Path) -> None:
    """60 Rust files with 20 functions each. The first of each calls `shared_total`, and the last is called by nothing."""
    (root / "src").mkdir(parents=True)
    (root / "docs").mkdir()
    (root / "tools").mkdir()
    (root / "Cargo.toml").write_text('[package]\nname = "orders"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8")
    (root / "src/shared.rs").write_text("pub fn shared_total(items: &[u64]) -> u64 { items.iter().sum() }\n", encoding="utf-8")
    modules = ["pub mod shared;"]
    for f in range(FILES):
        modules.append(f"pub mod part_{f};")
        lines = ["use crate::shared::shared_total;", f"pub fn step_{f}_0(items: &[u64]) -> u64 {{ shared_total(items) }}"]
        lines += [f"pub fn step_{f}_{n}(items: &[u64]) -> u64 {{ step_{f}_{n - 1}(items) }}" for n in range(1, EACH)]
        (root / f"src/part_{f}.rs").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (root / "src/lib.rs").write_text("\n".join(modules) + "\n", encoding="utf-8")
    (root / "tools/report.py").write_text("import json\n\n\ndef read_orders(path):\n    return json.loads(open(path).read())\n", encoding="utf-8")
    text = ["# Steps\n\nHow an order is added up.\n"]
    for n in range(SECTIONS):
        text.append(f"## Step {n}\n\nThe function `step_{n % FILES}_{n % EACH}` takes the items. " + "It adds them up and gives the sum back. " * 6 + "\n")
    (root / "docs/steps.md").write_text("\n".join(text), encoding="utf-8")


def leio(command: str, root: Path, *args: str) -> dict:
    """What `leio-code <args> --json` answers of the repository."""
    done = subprocess.run([command, *args, "--repo", str(root), "--json"], capture_output=True, text=True, timeout=120, cwd=root, env={**os.environ, "NO_COLOR": "1"})
    assert done.returncode == 0, (args, done.returncode, done.stderr[-500:])
    return json.loads(done.stdout[done.stdout.index("{"):])


def index(command: str, root: Path) -> None:
    leio(command, root, "index")
    leio(command, root, "knowledge", "compile")
    leio(command, root, "graph", "symbols-in", "src/shared.rs")  # the first question makes the graph, and says so
