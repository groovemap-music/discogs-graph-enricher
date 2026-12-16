"""The READMEs must say that records Discogs drops stay in the graph.

Maintenance only deletes sha256-less isolated stubs; nothing sweeps records a newer dump
no longer contains. A reader must not be left to assume otherwise.
"""

from pathlib import Path


ROOT = Path(__file__).parent.parent


def test_root_readme_states_removed_records_are_kept() -> None:
    text = (ROOT / "README.md").read_text()
    assert "Records Discogs removes are marked, not deleted" in text
    assert "removed_from_discogs" in text


def test_service_readme_states_removed_records_are_kept() -> None:
    text = (ROOT / "graphinator" / "README.md").read_text()
    assert "Removed records are marked, never deleted" in text
    assert "removed_from_discogs" in text
