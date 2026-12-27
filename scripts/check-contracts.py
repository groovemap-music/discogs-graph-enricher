"""Verify promoted contracts, generated binding, and immutable dependency pins."""

import json
import re
import tomllib
from hashlib import sha256
from pathlib import Path

from label_placeholders import constants_in, pin


ROOT = Path(__file__).resolve().parents[1]


def digest(path: Path) -> str:
    """Return the hexadecimal SHA-256 digest for a file."""
    return sha256(path.read_bytes()).hexdigest()


catalog_source = json.loads((ROOT / "contracts/catalog-events/v1/source.json").read_text())
persistence_source = json.loads((ROOT / "contracts/persistence/v1/source.json").read_text())
compatibility = json.loads((ROOT / "contracts/persistence/v1/compatibility.json").read_text())
runtime_attestation = json.loads((ROOT / "contracts/runtime/v1/source.json").read_text())
with (ROOT / "pyproject.toml").open("rb") as source:
    pyproject = tomllib.load(source)

assert digest(ROOT / "contracts/catalog-events/v1/contract.json") == catalog_source["contract_sha256"]
# The contract names its event schema and pins its digest; the schema is promoted with it.
catalog_contract = json.loads((ROOT / "contracts/catalog-events/v1/contract.json").read_text())
event_schema = ROOT / "contracts/catalog-events/v1" / catalog_contract["event_schema"]
assert event_schema.is_file(), f"{event_schema.relative_to(ROOT)} is named by the contract but not promoted"
assert digest(event_schema) == catalog_contract["event_schema_sha256"], (
    f"{event_schema.relative_to(ROOT)} differs from the event_schema_sha256 contract.json pins"
)
assert digest(ROOT / "graphinator/catalog_contract.py") == catalog_source["binding_sha256"]
# The version gate orders copies by the data event's dump_version: the pinned schema must declare
# it under the name the gate reads. It is optional (additive within v1), so the gate keeps
# handling records that lack it.
from graphinator.record_version import DUMP_VERSION_FIELD  # noqa: E402


data_event = json.loads(event_schema.read_text())["$defs"]["data"]
assert DUMP_VERSION_FIELD in data_event["properties"], f"the pinned event schema does not declare {DUMP_VERSION_FIELD}"
assert DUMP_VERSION_FIELD not in data_event["required"], f"the pinned event schema now requires {DUMP_VERSION_FIELD}; revisit the unversioned path"
assert digest(ROOT / "contracts/persistence/v1/compatibility.json") == persistence_source["contract_sha256"]
assert compatibility["contract"] == "groovemap.persistence"
assert compatibility["version"] == 1
assert compatibility["application_runtime"]["tested_version"] == "0.1.0"
runtime_source = pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]
assert runtime_source["rev"] == runtime_attestation["source_commit"]
assert runtime_attestation["compatibility_baseline"] == compatibility["application_runtime"]["tested_commit"]
assert runtime_attestation["source_repository"] == "https://github.com/groovemap-music/python-libraries"
assert len(runtime_attestation["source_tree"]) == 40
assert set(runtime_attestation["source_tree"]) <= set("0123456789abcdef")

label_placeholders = pin()
assert label_placeholders["producer_repository"] == "https://github.com/groovemap-music/catalog-api"
assert len(label_placeholders["producer_commit"]) == 40
assert set(label_placeholders["producer_commit"]) <= set("0123456789abcdef")
consumer = constants_in((ROOT / label_placeholders["consumer_module"]).read_text())
assert consumer == label_placeholders["constants"], (
    f"{label_placeholders['consumer_module']} carries placeholder-label constants that differ from catalog-api's "
    f"at {label_placeholders['producer_commit']}: {consumer} != {label_placeholders['constants']}"
)

# The startup constraint check lists exactly the key constraints promoted from database-schema.
from graphinator.schema_check import REQUIRED_KEY_CONSTRAINTS  # noqa: E402


neo4j_schema = json.loads((ROOT / "contracts/neo4j-schema/v1/constraints.json").read_text())
assert neo4j_schema["contract"] == "groovemap.neo4j-key-constraints"
assert neo4j_schema["producer_repository"] == "https://github.com/groovemap-music/database-schema"
assert len(neo4j_schema["producer_commit"]) == 40
assert set(neo4j_schema["producer_commit"]) <= set("0123456789abcdef")
assert [(c["name"], c["label"], c["property"]) for c in neo4j_schema["constraints"]] == list(REQUIRED_KEY_CONSTRAINTS), (
    "graphinator/schema_check.py REQUIRED_KEY_CONSTRAINTS differs from contracts/neo4j-schema/v1/constraints.json"
)
for constraint in neo4j_schema["constraints"]:
    shape = re.fullmatch(r"CREATE CONSTRAINT (\w+) IF NOT EXISTS FOR \((\w+):(\w+)\) REQUIRE (\w+)\.(\w+) IS UNIQUE", constraint["statement"])
    assert shape, f"{constraint['name']}: statement is not a single-property uniqueness constraint"
    name, alias, label, ref, prop = shape.groups()
    assert (name, label, prop) == (constraint["name"], constraint["label"], constraint["property"]) and alias == ref, constraint["name"]
