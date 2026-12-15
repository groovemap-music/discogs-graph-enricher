"""Verify promoted contracts, generated binding, and immutable dependency pins."""

import json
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
