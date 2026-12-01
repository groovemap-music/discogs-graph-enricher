"""Tests for the check that holds the runtime image to uv.lock."""

import importlib.util
from pathlib import Path

import pytest


ROOT = Path(__file__).parent.parent
SPEC = importlib.util.spec_from_file_location("check_image_deps", ROOT / "scripts" / "check-image-deps.py")
assert SPEC and SPEC.loader
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

EXPORT = """\
# comment
multidict==6.9.1
    # via yarl
typing-extensions==4.16.0 ; python_full_version < '3.15'
"""
LOCKED = {"multidict": "6.9.1", "typing-extensions": "4.16.0"}
INSTALLED = [("multidict", "6.9.1"), ("typing_extensions", "4.16.0")]


def test_parse_export_reads_pins_and_skips_comments() -> None:
    assert check.parse_export(EXPORT) == LOCKED


def test_parse_export_rejects_a_line_without_an_exact_pin() -> None:
    with pytest.raises(ValueError, match="unparseable"):
        check.parse_export("multidict>=6\n")


def test_source_built_versions_come_from_the_repository_lock() -> None:
    versions = check.locked_versions((ROOT / "uv.lock").read_text(), check.SOURCE_BUILT)

    assert sorted(versions) == sorted(check.SOURCE_BUILT)


def test_a_source_built_package_missing_from_the_lock_fails() -> None:
    with pytest.raises(ValueError, match="groovemap-runtime"):
        check.locked_versions('[[package]]\nname = "other"\nversion = "1"\n', ("groovemap-runtime",))


def test_expected_set_covers_the_export_and_the_source_built_distributions() -> None:
    expected = check.expected_distributions()

    assert {"multidict", "neo4j-rust-ext", *check.SOURCE_BUILT} <= set(expected)
    assert "pytest" not in expected


def test_matching_environment_passes() -> None:
    assert check.compare(LOCKED, INSTALLED) == []


@pytest.mark.parametrize(
    ("installed", "message"),
    [
        ([("multidict", "7.2.1"), INSTALLED[1]], "multidict: installed 7.2.1 but uv.lock pins 6.9.1"),
        (INSTALLED[1:], "locked distribution not installed: multidict==6.9.1"),
        ([*INSTALLED, ("requests", "2.0")], "installed distribution not in uv.lock: requests==2.0"),
        ([*INSTALLED, ("Multidict", "6.9.1")], "installed more than once: multidict"),
    ],
)
def test_mismatched_environment_fails(installed: list[tuple[str, str]], message: str) -> None:
    assert any(message in error for error in check.compare(LOCKED, installed))
