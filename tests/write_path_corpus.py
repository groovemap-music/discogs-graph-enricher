"""Catalog events that exercise every part of the two write paths, shared by the parity tests.

``ROUNDS`` is two imports of the same entities: the first writes them, the second changes
most of them so the prunes have stale edges to remove. Each round lists records per data
type, in the order the queues are drained. The records carry the shapes where the paths
used to disagree: a release whose first label has a
catalog number, blank genres and styles, and artists, labels and masters without a name or
title.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any


DATA_TYPE_ORDER = ("artists", "labels", "masters", "releases")


def _company(name: str, role: str, discogs_id: int | None) -> dict[str, Any]:
    return {
        "name": name,
        "discogs_id": discogs_id,
        "role": role,
        "role_category": "pressing",
        "catno": None,
        "source": {"provider": "discogs", "entity_type": "17"},
    }


def _companies(*items: dict[str, Any]) -> dict[str, Any]:
    return {
        "companies_version": "1",
        "items": list(items),
        "role_categories": sorted({item["role_category"] for item in items}),
        "unmapped": {"roles": []},
    }


def _media_fixture(name: str) -> dict[str, Any]:
    """Return one design-repository media fixture (raw formats in, canonical block out)."""
    fixture: dict[str, Any] = json.loads((Path(__file__).parent / "fixtures" / "media" / f"{name}.json").read_text())
    return fixture


_BOX_SET = _media_fixture("discogs-box-set-cd-and-vinyl")
_SEVEN_INCH = _media_fixture("discogs-7-inch-45-single")

_FIRST: dict[str, list[dict[str, Any]]] = {
    "artists": [
        {
            "id": "A1",
            "name": "Group",
            "sha256": "a1-v1",
            "members": [{"id": "A2", "name": "Member"}, {"id": "A3"}, {"name": "No Id"}],
            "aliases": [{"id": "A4"}],
        },
        {"id": "A2", "name": "Member", "sha256": "a2-v1", "groups": [{"id": "A1"}]},
        # No name: neither path may invent one.
        {"id": "A5", "sha256": "a5-v1"},
        # Referenced below by the JSON integer 77: one node, whatever the reference's type.
        {"id": "77", "name": "Integer Artist", "sha256": "a77-v1"},
    ],
    "labels": [
        {"id": "L1", "name": "Parent", "sha256": "l1-v1", "sublabels": [{"id": "L2"}, {"id": "L3"}]},
        {"id": "L2", "name": "Child", "sha256": "l2-v1", "parentLabel": {"id": "L1", "name": "Parent"}},
        {"id": "L4", "sha256": "l4-v1"},
        # The catalog contract's own release fixture sends this label's id as an integer.
        {"id": "895", "name": "Integer Label", "sha256": "l895-v1"},
    ],
    "masters": [
        {
            "id": "M1",
            "title": "Master One",
            "year": 1977,
            "sha256": "m1-v1",
            "artists": [{"id": "A1", "name": "Group"}],
            "genres": ["Rock", ""],
            "styles": ["Punk", "", "New Wave"],
        },
        {"id": "M2", "sha256": "m2-v1", "genres": ["Rock", "Pop"], "styles": ["Power Pop"]},
    ],
    "releases": [
        {
            "id": "8",
            "title": "Release Eight",
            "year": 1977,
            "country": "UK",
            "sha256": "r8-v1",
            "master_id": "M1",
            "artists": [{"id": "A1", "name": "Group"}, {"id": "A6", "name": " Stub Artist "}, {"id": "A7"}],
            "labels": [{"id": "L1", "name": "Parent", "catno": "CAT-001"}, {"id": "L5", "name": "Stub Label", "catno": "OTHER-2"}],
            "genres": ["Rock", ""],
            "styles": ["Punk", ""],
            "formats": _BOX_SET["input"]["formats"],
            "media": _BOX_SET["expected"],
            "companies": _companies(_company("Pressing Plant", "Pressed By", 300), _company("Cutting Room", "Lacquer Cut At", None)),
            "extraartists": [
                {"id": "A2", "name": "Member", "role": "Producer"},
                {"name": "Engineer Person", "role": "Engineer"},
                {"name": "", "role": "Mastered By"},
            ],
        },
        # Reference ids as JSON integers, the type the catalog contract's release fixture uses.
        {
            "id": "10",
            "sha256": "r10-v1",
            "artists": [{"id": 77, "name": "Integer Artist"}],
            "labels": [{"id": 895, "name": "Integer Label", "catno": "PB 41447"}],
        },
        # Masterless (the Discogs "0" sentinel), no labels, no title, no year, blank country.
        {"id": "9", "sha256": "r9-v1", "master_id": "0", "country": "  ", "genres": ["Jazz"], "styles": ["Bebop", "Hard Bop"]},
    ],
}


def _second() -> dict[str, list[dict[str, Any]]]:
    """The second import: changed hashes, dropped and added associations.

    ``MEMBER_OF`` and ``SUBLABEL_OF`` are asserted by both ends, and an edge goes only when
    neither end's latest record lists it (see :mod:`graphinator.relationship_projection`), so
    this round drops each such relation from both records, one with an empty list and one
    with the key left out, as the producer does.
    """
    rounds = copy.deepcopy(_FIRST)
    artists = {record["id"]: record for record in rounds["artists"]}
    artists["A1"].update(sha256="a1-v2", members=[{"id": "A3"}], aliases=[])
    artists["A2"].update(sha256="a2-v2")
    del artists["A2"]["groups"]
    artists["A5"].update(sha256="a5-v2", name="Now Named")
    labels = {record["id"]: record for record in rounds["labels"]}
    labels["L1"].update(sha256="l1-v2", sublabels=[])
    labels["L2"].update(sha256="l2-v2", parentLabel=None)
    masters = {record["id"]: record for record in rounds["masters"]}
    masters["M1"].update(sha256="m1-v2", genres=["Jazz"], styles=["Fusion", ""], artists=[])
    releases = {record["id"]: record for record in rounds["releases"]}
    releases["8"].update(
        sha256="r8-v2",
        master_id="M2",
        artists=[{"id": "A6", "name": "Renamed Stub"}],
        labels=[{"id": "L5", "name": "Stub Label"}],
        genres=["Pop"],
        styles=[],
        formats=_SEVEN_INCH["input"]["formats"],
        media=_SEVEN_INCH["expected"],
        companies=_companies(_company("Pressing Plant", "Pressed By", 300)),
        extraartists=[{"name": "Engineer Person", "role": "Engineer"}],
    )
    # Unchanged: the version gate skips it on both paths.
    return rounds


ROUNDS: list[dict[str, list[dict[str, Any]]]] = [_FIRST, _second()]


def rounds() -> list[dict[str, list[dict[str, Any]]]]:
    """Return a fresh copy of every round, so no test can leak a mutation into another."""
    return copy.deepcopy(ROUNDS)
