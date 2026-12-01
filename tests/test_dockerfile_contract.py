"""Static regression tests for the repository-owned runtime image."""

import re
import shlex
from pathlib import Path


ROOT = Path(__file__).parent.parent
DOCKERFILE = (ROOT / "Dockerfile").read_text()
SENSITIVE_ENV = re.compile(r"(?:PASSWORD|USERNAME|SECRET|TOKEN|CREDENTIAL|PRIVATE_KEY)(?:$|_)")


def _instructions() -> list[str]:
    instructions: list[str] = []
    parts: list[str] = []
    for raw_line in DOCKERFILE.splitlines():
        line = raw_line.strip()
        if not parts and (not line or line.startswith("#")):
            continue
        continued = line.endswith("\\")
        parts.append(line.removesuffix("\\").rstrip())
        if not continued:
            instructions.append(" ".join(parts))
            parts.clear()
    return instructions


def test_image_metadata_uses_repository_name() -> None:
    assert 'org.opencontainers.image.title="discogs-graph-enricher"' in DOCKERFILE
    assert "github.com/groovemap-music/discogs-graph-enricher" in DOCKERFILE


def test_runtime_user_is_numeric_and_non_root() -> None:
    users = [line.removeprefix("USER ") for line in _instructions() if line.startswith("USER ")]
    assert users
    assert users[-1] in {"1000:1000", "${UID}:${GID}"}


def test_healthcheck_uses_exec_form() -> None:
    healthchecks = [line for line in _instructions() if line.startswith("HEALTHCHECK ")]
    assert healthchecks
    assert 'CMD ["' in healthchecks[0]


def test_image_does_not_persist_credential_placeholders() -> None:
    for instruction in _instructions():
        if instruction.startswith("ENV "):
            keys = (assignment.split("=", 1)[0] for assignment in shlex.split(instruction.removeprefix("ENV ")))
            assert not [key for key in keys if SENSITIVE_ENV.search(key)]


def test_healthcheck_honours_health_port_with_role_default() -> None:
    healthcheck = next(line for line in _instructions() if line.startswith("HEALTHCHECK "))
    assert "os.environ.get('HEALTH_PORT', '8001')" in healthcheck
    assert "EXPOSE 8001" in _instructions()


def test_dependencies_are_installed_from_the_hashed_lock_export() -> None:
    installs = [command.strip() for line in _instructions() if line.startswith("RUN ") for command in line.split("&&")]
    installs = [command.removeprefix("RUN ") for command in installs if "uv pip install" in command]

    assert installs == [
        "uv pip install --python /app/.venv/bin/python --require-hashes --requirements /wheels/requirements.txt",
        # Only the two source-built distributions, and neither may pull anything in.
        "uv pip install --python /app/.venv/bin/python --no-deps /wheels/*.whl .",
    ]
    assert "uv pip check --python /app/.venv/bin/python" in DOCKERFILE


def test_lock_export_is_frozen_and_keeps_hashes() -> None:
    script = (ROOT / "scripts" / "prepare-runtime-wheel.sh").read_text()
    export = script[script.index("uv export") :].replace("\\\n", " ").splitlines()[0].split()

    for flag in ("--frozen", "--no-dev", "--no-emit-project"):
        assert flag in export
    assert export[export.index("--output-file") + 1] == ".build/requirements.txt"
    assert "--no-hashes" not in export
