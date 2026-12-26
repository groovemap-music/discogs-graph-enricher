"""The dependency audit must stay clean without suppressions.

The vulnerable ``orjson`` 3.13.0 (PYSEC-2026-4403/4404/4405/4406, no fixed
release) was replaced by the patched ``meteorjson`` codec.  These checks fail
if the vulnerable package returns to the lock or if the audit is silenced
instead of fixed.
"""

import re
import tomllib
from pathlib import Path


ROOT = Path(__file__).parent.parent


def _locked_names() -> set[str]:
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    return {package["name"] for package in lock["package"]}


def test_vulnerable_orjson_is_not_locked() -> None:
    names = _locked_names()
    assert "orjson" not in names
    assert "meteorjson" in names


def test_runtime_dependency_is_the_patched_codec() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    names = {re.split(r"[<>=!~\[ ;]", dep, maxsplit=1)[0] for dep in project["dependencies"]}
    assert "meteorjson" in names
    assert "orjson" not in names


def test_audit_recipe_has_no_suppressions() -> None:
    justfile = (ROOT / "Justfile").read_text()
    match = re.search(r"^audit:\n((?:[ \t]+.*\n?)+)", justfile, re.MULTILINE)
    assert match is not None
    body = match.group(1)
    assert "pip-audit" in body
    assert "--ignore-vuln" not in body
    assert "--ignore" not in body
