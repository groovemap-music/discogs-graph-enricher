"""Guards scripts/build-image.sh: the isolated Docker config keeps CLI plugin discovery.

Runs the real script against a stub ``docker`` on PATH, so no daemon is needed.
"""

import json
import os
import stat
import subprocess
from pathlib import Path


ROOT = Path(__file__).parent.parent
SCRIPT = ROOT / "scripts" / "build-image.sh"

STUB_DOCKER = """#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  context)
    case "$2" in
      ls) echo "default" ;;
      inspect) echo "unix:///stub/docker.sock" ;;
    esac
    ;;
  --config)
    cp "$2/config.json" "$RECORD_DIR/config.json"
    shift 2
    printf '%s\\n' "$@" > "$RECORD_DIR/argv"
    printf '%s\\n' "${DOCKER_HOST:-}" > "$RECORD_DIR/docker_host"
    ;;
esac
"""


def _run_script(tmp_path: Path, env_overrides: dict[str, str]) -> Path:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    stub = bin_dir / "docker"
    stub.write_text(STUB_DOCKER)
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

    record = tmp_path / "record"
    record.mkdir()
    home = tmp_path / "home"
    home.mkdir()

    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "HOME": str(home),
        "RECORD_DIR": str(record),
    }
    env.update(env_overrides)
    subprocess.run(  # noqa: S603
        ["bash", str(SCRIPT)],  # noqa: S607
        cwd=tmp_path,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    return record


def test_isolated_config_points_at_operator_cli_plugins(tmp_path: Path) -> None:
    record = _run_script(tmp_path, {})

    config = json.loads((record / "config.json").read_text())
    assert config == {"cliPluginsExtraDirs": [str(tmp_path / "home" / ".docker" / "cli-plugins")]}


def test_isolated_config_carries_no_credentials(tmp_path: Path) -> None:
    record = _run_script(tmp_path, {})

    config = json.loads((record / "config.json").read_text())
    for secret_key in ("auths", "credsStore", "credHelpers", "currentContext"):
        assert secret_key not in config


def test_docker_config_env_overrides_plugin_location(tmp_path: Path) -> None:
    custom = tmp_path / "custom-config"
    record = _run_script(tmp_path, {"DOCKER_CONFIG": str(custom)})

    config = json.loads((record / "config.json").read_text())
    assert config["cliPluginsExtraDirs"] == [str(custom / "cli-plugins")]


def test_build_uses_buildx_and_loads_into_daemon(tmp_path: Path) -> None:
    record = _run_script(tmp_path, {})

    argv = (record / "argv").read_text().splitlines()
    assert argv[:3] == ["buildx", "build", "--load"]
    assert "--tag" in argv and "discogs-graph-enricher:local" in argv
    assert (record / "docker_host").read_text().strip() == "unix:///stub/docker.sock"
