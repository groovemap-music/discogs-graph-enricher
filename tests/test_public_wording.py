"""Shipped code and docs stay neutral: no private host name and no private ticket ids.

This repository is public and MIT licensed. Operational measurements say "the production host",
and bead ids from the private tracker do not appear in code, docs or tests.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent

# Built from parts so this file does not contain the names it forbids.
_HOST = "lu" + "x"
# contracts/ is vendored from the producer at a pinned digest, so it is not ours to reword.
_FORBIDDEN = re.compile(rf"\b{_HOST}\b|\b(?:gm|hq)-[a-z0-9]+(?:-[a-z0-9]+)*-[a-z0-9]{{4}}\b", re.IGNORECASE)


def _tracked_text_files() -> list[Path]:
    out = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout  # noqa: S607
    paths = [ROOT / p for p in out.decode().split("\0") if p]
    return [p for p in paths if p.is_file() and p.relative_to(ROOT).parts[0] != "contracts"]


def test_no_private_host_or_ticket_ids_in_tracked_files() -> None:
    hits: list[str] = []
    for path in _tracked_text_files():
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError, OSError:
            continue
        for number, line in enumerate(text.splitlines(), start=1):
            if _FORBIDDEN.search(line):
                hits.append(f"{path.relative_to(ROOT)}:{number}")
    assert not hits, "private host or ticket id named in: " + ", ".join(hits)
