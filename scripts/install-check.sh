#!/usr/bin/env bash
set -euo pipefail

sdists=(dist/*.tar.gz)
if [[ ${#sdists[@]} -ne 1 || ! -f "${sdists[0]}" ]]; then
  echo "ERROR expected exactly one sdist in dist/" >&2
  exit 1
fi
uv run python scripts/check-sdist-contents.py "${sdists[0]}"

bash scripts/prepare-runtime-wheel.sh
enricher_tmp="$(mktemp -d)"
trap 'rm -rf "${enricher_tmp}"' EXIT

uv venv "${enricher_tmp}/venv"
uv pip install --python "${enricher_tmp}/venv/bin/python" --require-hashes --requirements .build/requirements.txt
uv pip install --no-deps --python "${enricher_tmp}/venv/bin/python" ".build/runtime/$(basename "$(find .build/runtime -type f -name '*.whl' -print -quit)")[neo4j,otel,rabbitmq]"
uv pip install --python "${enricher_tmp}/venv/bin/python" --no-deps dist/*.whl
"${enricher_tmp}/venv/bin/python" -c 'import graphinator.graphinator; import graphinator.config'
