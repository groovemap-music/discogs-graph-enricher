"""Tests for the check that holds the sdist to the files git tracks."""

import importlib.util
import io
import subprocess
import tarfile
import tomllib
from pathlib import Path

import pytest


ROOT = Path(__file__).parent.parent
SPEC = importlib.util.spec_from_file_location("check_sdist_contents", ROOT / "scripts" / "check-sdist-contents.py")
assert SPEC and SPEC.loader
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

TRACKED = {"pyproject.toml", "README.md", "graphinator/__init__.py"}
# What a local build packed before the sdist had an include list (gm-discogs-graph-enricher-td5c).
LEAKED = [".beads/issues.jsonl", ".bh/state.json", ".claude/settings.json", ".repowise/wiki.db", ".100x/run.md", ".beads.gate.lock"]


def write_sdist(path: Path, names: list[str]) -> Path:
    with tarfile.open(path, "w:gz") as archive:
        for name in names:
            data = b"x"
            info = tarfile.TarInfo(f"groovemap_discogs_graph_enricher-0.0.0/{name}")
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
        folder = tarfile.TarInfo("groovemap_discogs_graph_enricher-0.0.0/graphinator")
        folder.type = tarfile.DIRTYPE
        archive.addfile(folder)
    return path


def test_an_sdist_of_exactly_the_tracked_files_passes(tmp_path: Path) -> None:
    sdist = write_sdist(tmp_path / "clean.tar.gz", [*sorted(TRACKED), "PKG-INFO"])

    assert check.sdist_files(sdist) == [*sorted(TRACKED), "PKG-INFO"]
    assert check.problems(check.sdist_files(sdist), TRACKED) == []


def test_private_tool_state_in_the_sdist_fails_naming_each_file(tmp_path: Path) -> None:
    sdist = write_sdist(tmp_path / "leaky.tar.gz", [*sorted(TRACKED), "PKG-INFO", *LEAKED])

    found = check.problems(check.sdist_files(sdist), TRACKED)

    assert len(found) == len(LEAKED)
    for name in LEAKED:
        assert any(problem.endswith(f": {name}") and problem.startswith("not tracked by git") for problem in found)


def test_a_tracked_file_left_out_of_the_sdist_fails() -> None:
    found = check.problems(["pyproject.toml", "README.md", "PKG-INFO"], TRACKED)

    assert found == ["tracked but missing from the sdist (add it to the sdist include list): graphinator/__init__.py"]


def test_an_sdist_without_pkg_info_fails() -> None:
    assert check.problems(sorted(TRACKED), TRACKED) == ["generated file missing from the sdist: PKG-INFO"]


def test_the_sdist_include_list_covers_every_tracked_top_level_entry() -> None:
    try:
        listing = subprocess.run(["git", "ls-files"], cwd=ROOT, check=True, capture_output=True, text=True).stdout  # noqa: S607
    except FileNotFoundError, subprocess.CalledProcessError:
        pytest.skip("not a git checkout")
    top_level = {f"/{name.split('/', 1)[0]}" for name in listing.splitlines()}
    include = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["hatch"]["build"]["targets"]["sdist"]["include"]

    assert set(include) == top_level
