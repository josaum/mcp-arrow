"""The released commands that the server runs, each downloaded once and checked before it is kept.

The versions and the checksums are those that were read: for a newer release, change them together, from the SHA256SUMS
of that release.
"""

import hashlib
import os
import platform
import sys
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Program:
    name: str
    version: str
    release: str  # the address that its files are under
    files: dict[tuple[str, str], tuple[str, str]]  # by system and machine, as `platform` calls them: the file and its SHA-256
    variable: str  # names one that is installed


LEIO_CODE = Program("leio-code", "2.8.0", "https://github.com/josaum/leio-code/releases/download/leio-code-plugin-v2.8.0", {
    ("Linux", "x86_64"): ("leio-code-linux-amd64", "855372d9c326354109c90439b88aba40273d9cc063acdc42d74476a80d9e87b6"),
    ("Darwin", "arm64"): ("leio-code-darwin-arm64", "e046c8eb36d72a952630694fa3a4997c5b71d851e0f4d102fffd200c3309ea08"),
    ("Darwin", "x86_64"): ("leio-code-darwin-amd64", "f468f6ccbcb3120dbfc227233597bdd85f99d9cb471b407fd5d2050d3e527697"),
    ("Windows", "AMD64"): ("leio-code-windows-amd64.exe", "dafe1de97f8aa0229dbd9ad81352efdb4f31933ea46eefad302a24016236933b"),
}, "LEIO_BIN")

# Not one before 0.2.1: earlier versions accept proofs of False.
LEANBC_ARROW = Program("leanbc-arrow", "0.2.1", "https://github.com/josaum/leanbc/releases/download/v0.2.1", {
    ("Linux", "x86_64"): ("leanbc-arrow-linux-amd64", "1a8d946f138e55b4fff6e707804ab7ae991e534d58426a5d101052c65c1657b9"),
    ("Linux", "aarch64"): ("leanbc-arrow-linux-arm64", "73f285688ec7dba536ae0eb8e793e82af7c4b634c7b3db3387b4050886411a91"),
    ("Darwin", "arm64"): ("leanbc-arrow-darwin-arm64", "06705cd55e1109ee17a7903ad1715f7f0db67d222c7f52b587a371e826792a43"),
    ("Darwin", "x86_64"): ("leanbc-arrow-darwin-amd64", "811856a9beb6bf1c2834e09afad21f5964491dccff010445e19e21fa42a29207"),
    ("Windows", "AMD64"): ("leanbc-arrow-windows-amd64.exe", "bef3d2187d6bd602596adc255cd65368188bac8ce5b8862f55f29be9adeb8e03"),
}, "LEANBC_ARROW")


class NotFetched(Exception):
    """Why there is no command, as a sentence."""


def cache() -> Path:
    """Where the server keeps the commands: the directory of this system for what can be fetched again."""
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or Path.home() / "AppData/Local"
    elif sys.platform == "darwin":
        base = Path.home() / "Library/Caches"
    else:
        base = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(base) / "mcp-arrow"


def fetch(directory: Path, program: Program) -> Path:
    """The command in `directory`, from there if its checksum is right, and from the release otherwise."""
    machine = (platform.system(), platform.machine())
    if machine not in program.files:
        raise NotFetched(f"{program.name} {program.version} has no release for {' '.join(machine)}. Build it, and name it with {program.variable}")
    name, checksum = program.files[machine]
    there = directory / f"{program.version}-{name}"
    try:
        if there.exists() and hashlib.sha256(there.read_bytes()).hexdigest() == checksum:
            return there.resolve()
        with urllib.request.urlopen(f"{program.release}/{name}", timeout=120) as answer:
            data = answer.read()
        if (got := hashlib.sha256(data).hexdigest()) != checksum:
            raise NotFetched(f"{program.release}/{name} has the checksum {got}, and {checksum} was expected. It is not kept")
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
        raise NotFetched(f"{program.name} {program.version} could not be downloaded from {program.release}/{name} to {directory}: {error}") from None
    return there.resolve()
