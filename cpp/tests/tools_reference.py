"""Writes cpp/TOOLS.md from what the server itself says: python3 cpp/tests/tools_reference.py cpp/TOOLS.md

It asks the server ($ARROW_MCP_SERVER, or cpp/build/arrow_mcp_server of this tree) for its instructions and its tools,
and needs no driver for that. Without the name of a file it prints. The file is written only when the server has
answered, so a tree without a build keeps the one it has. cpp/tests/test_docs.py fails when the file is not what this writes.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get("ARROW_MCP_SERVER") or ROOT / "cpp/build/arrow_mcp_server")
META = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}}
LIMITS = (("minimum", "from"), ("maximum", "to"), ("minProperties", "at least"), ("maxProperties", "at most"))


def plain(text: str) -> str:
    """As text in a table: what Markdown would take for a tag, for the end of a cell or for the end of a row is written out."""
    return " ".join(text.split("\n")).replace("<", "&lt;").replace("|", "\\|")


def reference(binary: Path = BINARY) -> str:
    asked = "".join(json.dumps({"jsonrpc": "2.0", "id": at, "method": method, "params": {"_meta": META}}) + "\n" for at, method in ((1, "server/discover"), (2, "tools/list")))
    said = subprocess.run([str(binary)], input=asked, capture_output=True, text=True, check=True, timeout=60).stdout
    answers = {answer["id"]: answer["result"] for answer in map(json.loads, said.splitlines())}
    out = ["# The tools of `arrow_mcp_server`", "",
           "Written by `cpp/tests/tools_reference.py` from the server's own answers to `server/discover` and `tools/list`, which is what a model reads. Do not edit it by hand.", "",
           "The server's `instructions`, which a host can give to the model before any call:", "",
           "> " + plain(answers[1]["instructions"]), ""]
    for tool in answers[2]["tools"]:
        schema, hints = tool["inputSchema"], tool.get("annotations", {})
        out += [f"## `{tool['name']}`", "", plain(tool["description"]), "",
                "Hints for the host: " + ", ".join(f"`{key}` {str(value).lower()}" for key, value in hints.items()) + ".", "",
                "| Argument | Type | Default | What it is |", "|---|---|---|---|"]
        for name, spec in schema.get("properties", {}).items():
            kind = spec.get("type", "any")
            kind = ", ".join(f"`{value}`" for value in spec["enum"]) if "enum" in spec else kind if isinstance(kind, str) else " or ".join(kind)
            limits = " ".join(f"{word} {spec[key]}" for key, word in LIMITS if key in spec)
            default = "required" if name in schema.get("required", []) else f"`{json.dumps(spec['default'])}`" if "default" in spec else ""
            out.append(f"| `{name}` | {kind}{', ' + limits if limits else ''} | {default} | {plain(spec.get('description', ''))} |")
        out.append("")
    return "\n".join(out)


if __name__ == "__main__":
    if not BINARY.exists():
        sys.exit(f"The server is not built: {BINARY}. Build it, or name another with ARROW_MCP_SERVER.")
    written = reference()
    if len(sys.argv) > 1:
        Path(sys.argv[1]).write_text(written, encoding="utf-8", newline="\n")
    else:
        sys.stdout.write(written)
