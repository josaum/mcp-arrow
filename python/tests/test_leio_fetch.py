"""How the server gets a leio-code of its own. A directory stands for the release."""

import hashlib
import platform
import stat
import sys
from pathlib import Path

import pytest

from mcp_arrow import leio_fetch


@pytest.fixture
def release(tmp_path, monkeypatch):
    """A release with a command for this machine. Returns its file."""
    there = tmp_path / "release"
    there.mkdir()
    command = there / "leio-code-here"
    command.write_bytes(b"the command")
    monkeypatch.setattr(leio_fetch, "RELEASE", there.as_uri())
    monkeypatch.setattr(leio_fetch, "FILES", {(platform.system(), platform.machine()): (command.name, hashlib.sha256(b"the command").hexdigest())})
    return command


def test_it_is_downloaded_once_and_can_be_started(release, tmp_path):
    kept = leio_fetch.fetch(tmp_path / "cache/deep")
    assert kept.read_bytes() == b"the command" and [file.name for file in kept.parent.iterdir()] == [kept.name]
    assert sys.platform == "win32" or kept.stat().st_mode & stat.S_IXUSR
    release.unlink()
    assert leio_fetch.fetch(tmp_path / "cache/deep") == kept


def test_one_that_was_changed_is_downloaded_again(release, tmp_path):
    kept = leio_fetch.fetch(tmp_path)
    kept.write_bytes(b"something else")
    assert leio_fetch.fetch(tmp_path).read_bytes() == b"the command"


def test_one_with_another_checksum_is_not_kept(release, tmp_path):
    release.write_bytes(b"not what was read")
    with pytest.raises(leio_fetch.NotFetched, match="was expected. It is not kept"):
        leio_fetch.fetch(tmp_path / "cache")
    assert not (tmp_path / "cache").exists()


def test_why_there_is_none_is_said(release, tmp_path, monkeypatch):
    release.unlink()
    with pytest.raises(leio_fetch.NotFetched, match="could not be downloaded from .*leio-code-here"):
        leio_fetch.fetch(tmp_path)
    monkeypatch.setattr(leio_fetch, "FILES", {})
    with pytest.raises(leio_fetch.NotFetched, match="has no release for .*LEIO_BIN"):
        leio_fetch.fetch(tmp_path)


def test_each_checksum_is_one_and_the_place_is_of_this_user():
    assert len(leio_fetch.FILES) == 4 and all(len(bytes.fromhex(checksum)) == 32 for _, checksum in leio_fetch.FILES.values())
    assert leio_fetch.cache().name == "mcp-arrow" and leio_fetch.cache().is_absolute() and isinstance(leio_fetch.cache(), Path)
