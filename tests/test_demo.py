"""`just demo` is the newcomer's way to see the service work; keep it wired to the contract and the pins."""

import importlib.util
import json
import re
import subprocess
from pathlib import Path


ROOT = Path(__file__).parent.parent
SPEC = importlib.util.spec_from_file_location("demo", ROOT / "scripts" / "demo.py")
assert SPEC and SPEC.loader
demo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(demo)

SCHEMA = json.loads((ROOT / "contracts/catalog-events/v1/schemas/event.schema.json").read_text())


def test_the_justfile_has_a_demo_recipe_running_the_demo_script() -> None:
    justfile = (ROOT / "Justfile").read_text()
    assert re.search(r"^demo:\n    bash scripts/demo\.sh$", justfile, re.MULTILINE)


def test_the_readme_quick_start_names_the_demo() -> None:
    assert "just demo" in (ROOT / "README.md").read_text()


def test_the_demo_publishes_one_contract_fixture_per_entity_then_each_file_complete() -> None:
    events = demo.build_events()
    entities = ["artists", "labels", "masters", "releases"]
    assert [entity for entity, _ in events] == entities * 2
    data, markers = events[:4], events[4:]
    assert all(event["type"] == "data" for _, event in data)
    assert all(event["type"] == "file_complete" and event["data_type"] == entity for entity, event in markers)


def test_every_demo_event_carries_the_fields_the_event_schema_requires() -> None:
    for _, event in demo.build_events():
        required = SCHEMA["$defs"][event["type"]]["required"]
        assert set(required) <= set(event)
        if "properties" in SCHEMA["$defs"][event["type"]] and not SCHEMA["$defs"][event["type"]]["additionalProperties"]:
            assert set(event) <= set(SCHEMA["$defs"][event["type"]]["properties"])


def test_the_demo_data_events_carry_a_dump_version_as_the_producer_stamps_it() -> None:
    declared = SCHEMA["$defs"]["data"]["properties"]
    assert "dump_version" in declared, "the pinned contract declares dump_version"
    for _, event in demo.build_events()[:4]:
        assert re.fullmatch(r"[0-9]{8}", event["dump_version"])


def test_the_demo_data_events_are_the_contracts_fixture_payloads() -> None:
    fixtures = demo.CONTRACT["fixture_payloads"]["discogs"]
    for entity, event in demo.build_events()[:4]:
        assert {key: event[key] for key in fixtures[entity]} == fixtures[entity]


def test_the_demo_and_the_integration_script_use_the_same_pinned_images() -> None:
    for name in ("demo.sh", "test-integration.sh"):
        text = (ROOT / "scripts" / name).read_text()
        assert "pinned-images.sh" in text
        assert "sha256:" not in text
    pins = (ROOT / "scripts" / "pinned-images.sh").read_text()
    assert len(re.findall(r"@sha256:[0-9a-f]{64}", pins)) == 2


def test_the_demo_script_parses_as_bash() -> None:
    for name in ("demo.sh", "pinned-images.sh", "test-integration.sh"):
        subprocess.run(["bash", "-n", str(ROOT / "scripts" / name)], check=True)  # noqa: S603, S607
