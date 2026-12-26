#!/usr/bin/env python3
"""Verify that every groovemap-music/automation workflow pin is the release it names.

A pin must read exactly ``@<40 lowercase hex> # vX.Y.Z``. With ``--remote`` the script also asks
the automation repository itself (``git ls-remote`` on its tag refs only) which commit the tag
peels to, and fails unless that is the pinned SHA. The SHA is never resolved directly, because a
SHA also resolves commits that only exist in forks.

Parsing fails closed: a line naming the automation repository that is not exactly a pin, any
backslash or bare carriage return in a workflow file, and quoted, flow, anchored or complex-key
``uses`` syntax are errors, since each could hide a reference from line matching.

Usage: check_automation_pin.py [--root DIR] [--remote] [--print WORKFLOW]
  --print WORKFLOW  print the single pinned SHA of that reusable workflow (for the hygiene recipe)
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path


AUTOMATION_URL = "https://github.com/groovemap-music/automation.git"
NAME = "groovemap-music/automation"

# Whitespace is matched with [ \t] on purpose: \s also matches CR, FF and VT.
PIN_LINE = re.compile(
    r"^[ \t]*(?:-[ \t]+)?uses:[ \t]+groovemap-music/automation/\.github/workflows/"
    r"(?P<file>[A-Za-z0-9._-]+\.ya?ml)@(?P<sha>[0-9a-f]{40}) # (?P<tag>v[0-9]+\.[0-9]+\.[0-9]+)$"
)
# Any other plain `uses:` line must be one unquoted token (and an optional comment).
PLAIN_USES = re.compile(r"^[ \t]*(?:-[ \t]+)?uses:[ \t]+[A-Za-z0-9./][^ \t\"'&*|>!{}\[\]%`]*(?:[ \t]+#.*)?$")
USES_KEY = re.compile(r"(?:^|[^A-Za-z0-9_-])[\"']?uses[\"']?[ \t]*:", re.IGNORECASE)
COMPLEX_KEY = re.compile(r"^[ \t]*(?:-[ \t]+)?\?")
SHA = re.compile(r"^[0-9a-f]{40}$")


class PinError(Exception):
    """A pin is malformed, hidden, or does not match its release tag."""


class Pin:
    def __init__(self, path: str, line: int, workflow: str, sha: str, tag: str) -> None:
        self.path, self.line, self.workflow, self.sha, self.tag = path, line, workflow, sha, tag

    def where(self) -> str:
        return f"{self.path}:{self.line}"


def parse_workflow(path: str, text: str) -> list[Pin]:
    """Return every automation pin in one workflow file, or raise PinError."""
    if "\\" in text:
        raise PinError(f"{path}: backslashes are not allowed in workflow files")
    if "\r" in text:
        raise PinError(f"{path}: carriage returns are not allowed in workflow files")
    pins: list[Pin] = []
    for number, line in enumerate(text.split("\n"), start=1):
        where = f"{path}:{number}"
        match = PIN_LINE.match(line)
        if match:
            pins.append(Pin(path, number, match["file"], match["sha"], match["tag"]))
            continue
        if NAME in line.lower():
            raise PinError(f"{where}: automation reference must be exactly '@<40 lowercase hex> # vX.Y.Z'")
        if COMPLEX_KEY.match(line):
            raise PinError(f"{where}: complex mapping keys are not allowed in workflow files")
        if USES_KEY.search(line) and not PLAIN_USES.match(line):
            raise PinError(f"{where}: 'uses' must be a plain unquoted 'uses: value' line")
    return pins


def collect(root: Path) -> list[Pin]:
    workflows = root / ".github" / "workflows"
    files = sorted([*workflows.glob("*.yml"), *workflows.glob("*.yaml")])
    pins: list[Pin] = []
    for file in files:
        # Decode the raw bytes: read_text() would apply universal newlines and turn a bare CR into LF
        # before parse_workflow() gets to reject it.
        text = file.read_bytes().decode("utf-8")
        pins.extend(parse_workflow(file.relative_to(root).as_posix(), text))
    return pins


def peeled_commit(tag: str, output: str) -> str:
    """Return the commit `refs/tags/<tag>` peels to, from `git ls-remote` output for that tag."""
    direct = f"refs/tags/{tag}"
    peeled = f"{direct}^{{}}"
    found: dict[str, str] = {}
    for line in output.split("\n"):
        if not line:
            continue
        match = re.fullmatch(r"([0-9a-f]{40})\t(\S+)", line)
        if not match or match[2] not in (direct, peeled) or match[2] in found:
            raise PinError(f"unexpected ls-remote line for {tag}: {line!r}")
        found[match[2]] = match[1]
    if direct not in found:
        raise PinError(f"tag {tag} does not exist in {NAME}")
    return found.get(peeled, found[direct])


def verify(pin: Pin, output: str) -> None:
    commit = peeled_commit(pin.tag, output)
    if commit != pin.sha:
        raise PinError(f"{pin.where()}: {pin.tag} peels to {commit}, but the pin is {pin.sha}")


def ls_remote(tag: str) -> str:
    refs = [f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"]
    result = subprocess.run(  # noqa: S603
        ["git", "ls-remote", AUTOMATION_URL, *refs],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    if result.returncode != 0:
        raise PinError(f"git ls-remote failed for {tag}: {result.stderr.strip()}")
    return result.stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--remote", action="store_true", help="verify each tag against the automation repository")
    parser.add_argument("--print", dest="workflow", help="print the single pinned SHA of this reusable workflow")
    args = parser.parse_args(argv)
    try:
        pins = collect(args.root)
        if not pins:
            raise PinError("no groovemap-music/automation pin found under .github/workflows")
        if args.remote:
            for tag in sorted({pin.tag for pin in pins}):
                output = ls_remote(tag)
                for pin in (p for p in pins if p.tag == tag):
                    verify(pin, output)
        if args.workflow:
            shas = {pin.sha for pin in pins if pin.workflow == args.workflow}
            if len(shas) != 1:
                raise PinError(f"{args.workflow} must be pinned to exactly one commit, found {len(shas)}")
            print(shas.pop())
    except PinError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
