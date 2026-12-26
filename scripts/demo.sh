#!/usr/bin/env bash
# Runs the service end to end against throwaway local Neo4j and RabbitMQ (the images pinned in
# pinned-images.sh, started on loopback only and removed on exit), publishes the contract's fixture
# events, and prints the graph they produced. Needs Docker and the images; pulls nothing itself
# beyond what `docker run` would for a missing pinned image.
set -euo pipefail

# shellcheck source=scripts/pinned-images.sh
source "$(dirname "${BASH_SOURCE[0]}")/pinned-images.sh"

container="groovemap-discogs-graph-demo-$$"
rabbitmq="${container}-rabbitmq"
password="demo-password-$$"

cleanup() {
    docker rm --force --volumes "${container}" "${rabbitmq}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_ready() {  # <name> <what> <command...>
    local name="$1" what="$2"
    shift 2
    for _attempt in $(seq 1 60); do
        if "$@" >/dev/null 2>&1; then
            return 0
        fi
        sleep 2
    done
    docker logs "${name}" >&2
    echo "${what} did not become ready within 120 seconds" >&2
    exit 1
}

docker run --detach --rm --name "${container}" --publish 127.0.0.1::7687 \
    --env "NEO4J_AUTH=neo4j/${password}" \
    --env NEO4J_server_memory_heap_initial__size=256m --env NEO4J_server_memory_heap_max__size=256m \
    "${NEO4J_PINNED_IMAGE}" >/dev/null
docker run --detach --rm --name "${rabbitmq}" --hostname "${rabbitmq}" --user rabbitmq --publish 127.0.0.1::5672 \
    --env RABBITMQ_DEFAULT_USER=groovemap --env RABBITMQ_DEFAULT_PASS=groovemap \
    "${RABBITMQ_PINNED_IMAGE}" >/dev/null

wait_ready "${container}" Neo4j docker exec "${container}" cypher-shell --username neo4j --password "${password}" "RETURN 1"
wait_ready "${rabbitmq}" RabbitMQ docker exec --user rabbitmq "${rabbitmq}" rabbitmq-diagnostics -q check_port_connectivity

neo4j_published="$(docker port "${container}" 7687/tcp | head -n 1)"
amqp_published="$(docker port "${rabbitmq}" 5672/tcp | head -n 1)"

DEMO_NEO4J_URI="bolt://127.0.0.1:${neo4j_published##*:}" \
DEMO_NEO4J_USER=neo4j \
DEMO_NEO4J_PASSWORD="${password}" \
DEMO_AMQP_PORT="${amqp_published##*:}" \
    uv run python scripts/demo.py
