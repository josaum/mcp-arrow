"""Downloads the released leio-code command, checks it, and prints where it is.

    export LEIO_CODE=$(python integrations/leio-code/fetch_leio_code.py <directory>)

The tests against the real command and the benchmark read LEIO_CODE. The version and the checksums are those that were
read: for a newer release, change them together, from the SHA256SUMS of that release.
"""

import hashlib
import platform
import sys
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


def fetch(directory: Path) -> Path:
    machine = (platform.system(), platform.machine())
    if machine not in FILES:
        sys.exit(f"leio-code {VERSION} has no release for {' '.join(machine)}")
    name, checksum = FILES[machine]
    there = directory / f"{VERSION}-{name}"
    if not there.exists() or hashlib.sha256(there.read_bytes()).hexdigest() != checksum:
        directory.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(f"{RELEASE}/{name}", timeout=120) as answer:
            data = answer.read()
        if (got := hashlib.sha256(data).hexdigest()) != checksum:
            sys.exit(f"{RELEASE}/{name} has the checksum {got}, and {checksum} was expected. It is not kept")
        part = there.with_name(there.name + ".part")
        part.write_bytes(data)
        part.chmod(0o755)
        part.replace(there)
    return there.resolve()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    print(fetch(Path(sys.argv[1])))
