"""How the server gets the commands that it runs. A directory stands for the release of one."""

import dataclasses
import hashlib
import platform
import stat
import sys
from pathlib import Path

import pytest

from mcp_arrow import leio_fetch


@pytest.fixture
def release(tmp_path, monkeypatch):
    """A release of leio-code with a command for this machine. Returns its file."""
    there = tmp_path / "release"
    there.mkdir()
    command = there / "leio-code-here"
    command.write_bytes(b"the command")
    files = {(platform.system(), platform.machine()): (command.name, hashlib.sha256(b"the command").hexdigest())}
    monkeypatch.setattr(leio_fetch, "LEIO_CODE", dataclasses.replace(leio_fetch.LEIO_CODE, release=there.as_uri(), files=files))
    return command


def test_it_is_downloaded_once_and_can_be_started(release, tmp_path):
    kept = leio_fetch.fetch(tmp_path / "cache/deep", leio_fetch.LEIO_CODE)
    assert kept.read_bytes() == b"the command" and [file.name for file in kept.parent.iterdir()] == [kept.name]
    assert sys.platform == "win32" or kept.stat().st_mode & stat.S_IXUSR
    release.unlink()
    assert leio_fetch.fetch(tmp_path / "cache/deep", leio_fetch.LEIO_CODE) == kept


def test_one_that_was_changed_is_downloaded_again(release, tmp_path):
    kept = leio_fetch.fetch(tmp_path, leio_fetch.LEIO_CODE)
    kept.write_bytes(b"something else")
    assert leio_fetch.fetch(tmp_path, leio_fetch.LEIO_CODE).read_bytes() == b"the command"


def test_one_with_another_checksum_is_not_kept(release, tmp_path):
    release.write_bytes(b"not what was read")
    with pytest.raises(leio_fetch.NotFetched, match="was expected. It is not kept"):
        leio_fetch.fetch(tmp_path / "cache", leio_fetch.LEIO_CODE)
    assert not (tmp_path / "cache").exists()


def test_why_there_is_none_is_said(release, tmp_path, monkeypatch):
    release.unlink()
    with pytest.raises(leio_fetch.NotFetched, match="could not be downloaded from .*leio-code-here"):
        leio_fetch.fetch(tmp_path, leio_fetch.LEIO_CODE)
    for program in (leio_fetch.LEIO_CODE, leio_fetch.LEANBC_ARROW):
        with pytest.raises(leio_fetch.NotFetched, match=f"{program.name} {program.version} has no release for .*{program.variable}"):
            leio_fetch.fetch(tmp_path, dataclasses.replace(program, files={}))


def test_each_checksum_is_one_and_the_place_is_of_this_user():
    for program, systems in ((leio_fetch.LEIO_CODE, 4), (leio_fetch.LEANBC_ARROW, 5)):
        checksums = {checksum for _, checksum in program.files.values()}
        assert len(checksums) == systems and all(len(bytes.fromhex(checksum)) == 32 for checksum in checksums)
        assert all(name.startswith(program.name) for name, _ in program.files.values())
    assert leio_fetch.cache().name == "mcp-arrow" and leio_fetch.cache().is_absolute() and isinstance(leio_fetch.cache(), Path)


def test_two_programs_lie_beside_each_other(release, tmp_path):
    other = dataclasses.replace(leio_fetch.LEIO_CODE, name="leanbc-arrow", version="9.9.9")
    first, second = (leio_fetch.fetch(tmp_path / "cache", program) for program in (leio_fetch.LEIO_CODE, other))
    assert first != second and {file.name for file in (tmp_path / "cache").iterdir()} == {first.name, second.name}
