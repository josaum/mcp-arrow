"""The released leio-code command, downloaded once and checked before it is kept.

The version and the checksums are those that were read: for a newer release, change them together, from the SHA256SUMS
of that release.
"""

import hashlib
import os
import platform
import sys
import tempfile
import urllib.request
from pathlib import Path

VERSION = "2.8.0"
RELEASE = f"https://github.com/josaum/leio-code/releases/download/leio-code-plugin-v{VERSION}"
FILES = {
    ("Linux", "x86_64"): ("leio-code-linux-amd64", "855372d9c326354109c90439b88aba40273d9cc063acdc42d74476a80d9e87b6"),
    ("Darwin", "arm64"): ("leio-code-darwin-arm64", "e046c8eb36d72a952630694fa3a4997c5b71d851e0f4d102fffd200c3309ea08"),
    ("Darwin", "x86_64"): ("leio-code-darwin-amd64", "f468f6ccbcb3120dbfc227233597bdd85f99d9cb471b407fd5d2050d3e527697"),
    ("Windows", "AMD64"): ("leio-code-windows-amd64.exe", "dafe1de97f8aa0229dbd9ad81352efdb4f31933ea46eefad302a24016236933b"),
}


class NotFetched(Exception):
    """Why there is no command, as a sentence."""


def cache() -> Path:
    """Where the server keeps the command: the directory of this system for what can be fetched again."""
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or Path.home() / "AppData/Local"
    elif sys.platform == "darwin":
        base = Path.home() / "Library/Caches"
    else:
        base = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(base) / "mcp-arrow"


def fetch(directory: Path) -> Path:
    """The command in `directory`, from there if its checksum is right, and from the release otherwise."""
    machine = (platform.system(), platform.machine())
    if machine not in FILES:
        raise NotFetched(f"leio-code {VERSION} has no release for {' '.join(machine)}. Build it, and name it with LEIO_BIN")
    name, checksum = FILES[machine]
    there = directory / f"{VERSION}-{name}"
    try:
        if there.exists() and hashlib.sha256(there.read_bytes()).hexdigest() == checksum:
            return there.resolve()
        with urllib.request.urlopen(f"{RELEASE}/{name}", timeout=120) as answer:
            data = answer.read()
        if (got := hashlib.sha256(data).hexdigest()) != checksum:
            raise NotFetched(f"{RELEASE}/{name} has the checksum {got}, and {checksum} was expected. It is not kept")
        directory.mkdir(parents=True, exist_ok=True)
        # Under a name of its own until it is whole: another server may fetch it at the same time.
        handle, part = tempfile.mkstemp(dir=directory, prefix=there.name, suffix=".part")
        try:
            with os.fdopen(handle, "wb") as file:
                file.write(data)
            os.chmod(part, 0o755)
            os.replace(part, there)
        except OSError:
            os.unlink(part)
            raise
    except OSError as error:
        raise NotFetched(f"leio-code {VERSION} could not be downloaded from {RELEASE}/{name} to {directory}: {error}") from None
    return there.resolve()
