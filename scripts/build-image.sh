#!/usr/bin/env bash
set -euo pipefail

# Build with an isolated Docker config so the operator's credential helper and
# auths never reach the build. The isolated config is empty apart from pointing
# the CLI at the operator's cli-plugins directory: Docker only searches
# <config>/cli-plugins (plus system dirs), so without this buildx is invisible
# on Homebrew Macs and `docker build` silently falls back to the legacy builder.
operator_config="${DOCKER_CONFIG:-${HOME}/.docker}"
docker_config="$(mktemp -d)"
trap 'rm -rf "${docker_config}"' EXIT
printf '{"cliPluginsExtraDirs": ["%s"]}\n' "${operator_config}/cli-plugins" > "${docker_config}/config.json"
# Fail loudly here if buildx is still not discoverable, rather than building with the legacy builder.
docker --config "${docker_config}" buildx version >/dev/null

active_context="$(docker context ls --format '{{if .Current}}{{.Name}}{{end}}' | sed -n '1p')"
docker_host="$(docker context inspect "${active_context}" --format '{{.Endpoints.docker.Host}}')"

# Explicit buildx (not the `docker build` alias) so a missing plugin fails loudly
# instead of falling back to the legacy builder; --load puts the image in the daemon.
DOCKER_HOST="${docker_host}" docker --config "${docker_config}" buildx build --load --tag discogs-graph-enricher:local .
