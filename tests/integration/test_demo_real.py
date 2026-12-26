"""The newcomer's demo path, on the disposable Neo4j and RabbitMQ: the service runs, the fixtures land, the graph prints."""

import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

import pytest


pytestmark = [
    pytest.mark.integration,
    pytest.mark.timeout(240),
    pytest.mark.skipif(not os.environ.get("RABBITMQ_URL"), reason="RABBITMQ_URL not set"),
]

ROOT = Path(__file__).resolve().parents[2]


def test_the_demo_script_shows_the_fixture_graph() -> None:
    env = {
        **os.environ,
        "DEMO_NEO4J_URI": os.environ["NEO4J_URI"],
        "DEMO_NEO4J_USER": os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"),
        "DEMO_NEO4J_PASSWORD": os.environ["NEO4J_INTEGRATION_PASSWORD"],
        "DEMO_AMQP_PORT": str(urlsplit(os.environ["RABBITMQ_URL"]).port),
    }
    done = subprocess.run([sys.executable, "scripts/demo.py"], cwd=ROOT, env=env, capture_output=True, text=True, check=False)

    assert done.returncode == 0, done.stdout + done.stderr
    for line in ("  Artist: 1", "  Label: ", "  Master: 1", "  Release: 1", "(Contract Release) -[ON]-> Label Contract Label"):
        assert line in done.stdout
