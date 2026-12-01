#!/usr/bin/env bash
set -euo pipefail

expected="8a2060f869c47ae9a8489b1305566c48eb368eb8"
expected_tree="b1761b6f3c60007ff4de9a37df72c4da109e7479"
runtime_repo="${GROOVEMAP_RUNTIME_REPO:-../python-libraries}"
runtime_checkout=

runtime_is_valid() {
  [[ -d "${runtime_repo}/.git" ]] &&
    [[ "$(git -C "${runtime_repo}" rev-parse HEAD)" = "${expected}" ]] &&
    [[ -z "$(git -C "${runtime_repo}" status --short)" ]]
}

if ! runtime_is_valid; then
  if [[ -n "${GROOVEMAP_RUNTIME_REPO:-}" ]]; then
    echo "GROOVEMAP_RUNTIME_REPO must be a clean checkout at ${expected}." >&2
    exit 2
  fi
  runtime_checkout="$(mktemp -d)"
  case "${runtime_checkout}" in
  /tmp/* | /private/tmp/* | /var/folders/*) ;;
  *)
    echo "Unexpected temporary checkout path: ${runtime_checkout}" >&2
    exit 2
    ;;
  esac
  trap 'rm -rf -- "${runtime_checkout}"' EXIT
  runtime_repo="${runtime_checkout}/python-libraries"
  git clone --quiet --filter=blob:none --no-checkout \
    https://github.com/groovemap-music/python-libraries.git "${runtime_repo}"
  git -C "${runtime_repo}" checkout --quiet "${expected}"
fi

if [[ "$(git -C "${runtime_repo}" rev-parse HEAD^{tree})" != "${expected_tree}" ]]; then
  echo "groovemap-runtime tree does not match the reviewed source tree ${expected_tree}." >&2
  exit 2
fi

mkdir -p .build/runtime
find .build/runtime -type f -name '*.whl' -delete
uv build --wheel --out-dir .build/runtime "${runtime_repo}"
# The image installs this hashed export of uv.lock. groovemap-runtime is a git source, which
# cannot be hashed, so it is installed from the wheel built above from the reviewed tree.
uv export \
  --frozen \
  --no-dev \
  --no-emit-project \
  --no-emit-package groovemap-runtime \
  --output-file .build/requirements.txt \
  >/dev/null
