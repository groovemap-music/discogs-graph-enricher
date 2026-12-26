set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

setup:
    just hygiene --fetch
    uv sync --dev --frozen

source-check: format-check lint contract-check (hygiene "--base" "origin/main")

format-check:
    uv run ruff format --check .

lint:
    uv run ruff check .

contract-check:
    uv run python scripts/check-contracts.py

# Compares the pinned placeholder-label constants with catalog-api on GitHub (needs the network).
contract-upstream:
    uv run python scripts/check-label-placeholders-upstream.py

secret-scan:
    gitleaks git --redact --no-banner
    gitleaks dir . --redact --no-banner

# CI's required publication-hygiene step, at the revision this repository pins reusable-ci.yml to.
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    verify=()
    # Before fetching any automation code, prove the pinned SHA is the commit its release tag names.
    if [[ "${1:-}" == --fetch ]]; then verify=(--remote); fi
    pin="$(python3 -I scripts/check_automation_pin.py ${verify[@]+"${verify[@]}"} --print reusable-ci.yml)"
    if [[ ! "$pin" =~ ^[0-9a-f]{40}$ ]]; then
      echo "ERROR .github/workflows/*.yml must pin reusable-ci.yml to exactly one full commit SHA" >&2
      exit 2
    fi
    cache="$(git rev-parse --git-common-dir)/publication-hygiene"
    script="$cache/$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      if [[ ! -s "$script" ]]; then
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$pin"
        git --git-dir="$work/source" show "$pin:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"

check: source-check typecheck coverage secret-scan build install-check license-check bump-preview

format:
    uv run ruff format .
    uv run ruff check --fix .

typecheck:
    uv run mypy

test:
    uv run pytest -m "not integration" --cov=graphinator --cov-report=term-missing --cov-report=xml

# Starts and removes a disposable, loopback-only Neo4j container.
test-integration:
    bash scripts/test-integration.sh

# Runs the service against throwaway local Neo4j and RabbitMQ (pinned images, loopback only, removed on exit),
# publishes the contract fixture events and prints the resulting graph. Needs Docker.
demo:
    bash scripts/demo.sh

coverage: test

build:
    uv build --out-dir dist --clear

install-check: build
    bash scripts/install-check.sh

license-check:
    uv run python scripts/check-license.py
    uv run pip-licenses --fail-on "GPL-2.0-only;GPL-3.0-only;AGPL-3.0-only"

audit:
    uv run pip-audit

prepare-runtime-wheel:
    bash scripts/prepare-runtime-wheel.sh

image: prepare-runtime-wheel
    bash scripts/build-image.sh
    docker run --rm --entrypoint /app/.venv/bin/python discogs-graph-enricher:local -c 'import graphinator.graphinator'
    test "$(docker run --rm --entrypoint /usr/bin/id discogs-graph-enricher:local -u):$(docker run --rm --entrypoint /usr/bin/id discogs-graph-enricher:local -g)" = "1000:1000"
    just image-deps-check

# The built image's installed distributions must be exactly the set uv.lock pins.
image-deps-check:
    uv run python scripts/check-image-deps.py discogs-graph-enricher:local

bump-preview:
    uv run python scripts/check_bump_preview.py

# Update local version metadata and changelog only; do not commit, tag, push, or publish.
# The wrapper keeps hand-written Unreleased notes under the new version (see its docstring).
bump:
    uv run python scripts/bump_keeping_release_notes.py
    uv lock

release-dry-run: check
    bash scripts/release-dry-run.sh
