#!/usr/bin/env python3
"""Check that the built sdist holds exactly the files git tracks, plus PKG-INFO.

A local checkout carries untracked tool state (.beads, .bh, .claude, .repowise, .100x and
worktree files) that hatchling would pack unless pyproject.toml's sdist include list keeps it
out. The check fails when the sdist holds a file git does not track, or leaves out a tracked
one, so a local build ships the same files as a build from a clean checkout.
"""

import argparse
import subprocess
import sys
import tarfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
GENERATED = frozenset({"PKG-INFO"})


def sdist_files(sdist: Path) -> list[str]:
    """Return the sdist's regular files, relative to its top-level folder."""
    with tarfile.open(sdist, "r:gz") as archive:
        return [member.name.split("/", 1)[1] for member in archive.getmembers() if member.isfile() and "/" in member.name]


def tracked_files(root: Path) -> set[str]:
    """Return the files git tracks under root that exist on disk."""
    listing = subprocess.run(["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True, text=True).stdout  # noqa: S607
    return {name for name in listing.split("\0") if name and (root / name).is_file()}


def problems(files: list[str], tracked: set[str]) -> list[str]:
    """Name every file the sdist should not hold and every tracked file it leaves out."""
    shipped = set(files)
    found = [f"not tracked by git (keep it out of the sdist, or git add it): {name}" for name in sorted(shipped - tracked - GENERATED)]
    found += [f"tracked but missing from the sdist (add it to the sdist include list): {name}" for name in sorted(tracked - shipped)]
    found += [f"generated file missing from the sdist: {name}" for name in sorted(GENERATED - shipped)]
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdist", type=Path)
    args = parser.parse_args()
    found = problems(sdist_files(args.sdist), tracked_files(ROOT))
    for problem in found:
        print(f"ERROR {args.sdist.name}: {problem}", file=sys.stderr)
    if found:
        return 1
    print(f"{args.sdist.name}: holds exactly the tracked files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
