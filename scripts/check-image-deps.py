#!/usr/bin/env python3
"""Check that a built image's Python environment is exactly the set uv.lock pins.

The expected set is the frozen, non-dev export of uv.lock, plus the two distributions the
export leaves out because they are built from source: this project and groovemap-runtime.
The check fails when a locked distribution is missing or at a different version, or when
the image holds a distribution the lock does not name.
"""

import argparse
import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PROJECT = "groovemap-discogs-graph-enricher"
SOURCE_BUILT = (PROJECT, "groovemap-runtime")
PIN = re.compile(r"^(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]*\])?==(?P<version>[^\s;\\]+)")
LIST_INSTALLED = (
    "import json; from importlib.metadata import distributions; "
    "print(json.dumps([[dist.metadata['Name'], dist.version] for dist in distributions()]))"
)


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_export(text: str) -> dict[str, str]:
    """Return the pins in a `uv export --no-hashes` requirements file."""
    pins: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = PIN.match(line)
        if match is None:
            raise ValueError(f"unparseable export line: {line!r}")
        pins[normalize(match["name"])] = match["version"]
    return pins


def locked_versions(lock: str, names: tuple[str, ...]) -> dict[str, str]:
    """Return the versions uv.lock records for the named packages."""
    versions = {package["name"]: package["version"] for package in tomllib.loads(lock)["package"] if package["name"] in names}
    missing = sorted(set(names) - set(versions))
    if missing:
        raise ValueError(f"uv.lock does not name: {', '.join(missing)}")
    return versions


def compare(locked: dict[str, str], installed: list[tuple[str, str]]) -> list[str]:
    errors: list[str] = []
    found: dict[str, str] = {}
    for raw_name, version in installed:
        name = normalize(raw_name)
        if name in found:
            errors.append(f"distribution installed more than once: {name}")
        found[name] = version
    for name, version in sorted(locked.items()):
        if name not in found:
            errors.append(f"locked distribution not installed: {name}=={version}")
        elif found[name] != version:
            errors.append(f"{name}: installed {found[name]} but uv.lock pins {version}")
    errors.extend(f"installed distribution not in uv.lock: {name}=={found[name]}" for name in sorted(set(found) - set(locked)))
    return errors


def run(*command: str) -> str:
    executable = shutil.which(command[0])
    if executable is None:
        raise RuntimeError(f"{command[0]} is required")
    return subprocess.run(  # noqa: S603 -- executable is resolved from the operator's PATH
        [executable, *command[1:]],
        cwd=ROOT,
        capture_output=True,
        check=True,
        text=True,
        timeout=120,
    ).stdout


def expected_distributions() -> dict[str, str]:
    export = run("uv", "export", "--frozen", "--no-dev", "--no-emit-project", "--no-emit-package", "groovemap-runtime", "--no-hashes")
    return parse_export(export) | locked_versions((ROOT / "uv.lock").read_text(), SOURCE_BUILT)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="image to inspect")
    image = parser.parse_args().image
    locked = expected_distributions()
    listing = run("docker", "run", "--rm", "--network", "none", "--entrypoint", "/app/.venv/bin/python", image, "-c", LIST_INSTALLED)
    errors = compare(locked, [(name, version) for name, version in json.loads(listing)])
    for error in errors:
        print(f"FAIL {error}", file=sys.stderr)
    if errors:
        return 1
    print(f"OK {image} holds exactly the {len(locked)} distributions uv.lock pins")
    return 0


if __name__ == "__main__":
    sys.exit(main())
