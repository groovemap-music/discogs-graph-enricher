"""Offline tests for the automation pin verifier, on recorded `git ls-remote` output."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts import check_automation_pin as pin_check


SHA = "8e00573c94eac5e4f9a5cad6b989b51f6572fde5"
TAG_OBJECT = "1127a8f8" + "0" * 32
OTHER = "f" * 40
USES = "uses: groovemap-music/automation/.github/workflows/reusable-ci.yml"
GOOD = f"jobs:\n  required:\n    {USES}@{SHA} # v0.1.0\n"

ANNOTATED = f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0^{{}}\n"
LIGHTWEIGHT = f"{SHA}\trefs/tags/v0.1.0\n"


def _pin() -> pin_check.Pin:
    (pin,) = pin_check.parse_workflow("ci.yml", GOOD)
    return pin


def test_pin_shape_is_read() -> None:
    pin = _pin()
    assert (pin.sha, pin.tag, pin.workflow) == (SHA, "v0.1.0", "reusable-ci.yml")


def test_any_future_release_has_the_same_shape() -> None:
    text = GOOD.replace(SHA, OTHER).replace("v0.1.0", "v12.3.45")
    assert pin_check.parse_workflow("ci.yml", text)[0].tag == "v12.3.45"


def test_annotated_tag_matches_on_the_peeled_commit() -> None:
    pin_check.verify(_pin(), ANNOTATED)


def test_lightweight_tag_matches_on_the_direct_line() -> None:
    pin_check.verify(_pin(), LIGHTWEIGHT)


def test_annotated_tag_object_is_not_the_commit() -> None:
    with pytest.raises(pin_check.PinError, match="peels to"):
        pin_check.verify(_pin(), f"{SHA}\trefs/tags/v0.1.0\n{OTHER}\trefs/tags/v0.1.0^{{}}\n")


def test_mismatched_sha_fails() -> None:
    with pytest.raises(pin_check.PinError, match="peels to"):
        pin_check.verify(_pin(), f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{OTHER}\trefs/tags/v0.1.0^{{}}\n")


@pytest.mark.parametrize("output", ["", "\n"])
def test_missing_tag_fails(output: str) -> None:
    with pytest.raises(pin_check.PinError, match="does not exist"):
        pin_check.verify(_pin(), output)


@pytest.mark.parametrize(
    "output",
    [
        f"{SHA}\trefs/heads/refs/tags/v0.1.0\n",
        f"{SHA}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0\n",
        f"{SHA} refs/tags/v0.1.0\n",
        f"{SHA[:10]}\trefs/tags/v0.1.0\n",
    ],
)
def test_unexpected_ls_remote_output_fails_closed(output: str) -> None:
    with pytest.raises(pin_check.PinError, match="unexpected"):
        pin_check.verify(_pin(), output)


@pytest.mark.parametrize(
    "line",
    [
        f"    {USES}@{SHA}",
        f"    {USES}@{SHA} #v0.1.0",
        f"    {USES}@{SHA}  # v0.1.0",
        f"    {USES}@{SHA} # v0.1",
        f"    {USES}@{SHA} # v0.1.0 ",
        f"    {USES}@{SHA} # v0.1.0 extra",
        f"    {USES}@{SHA.upper()} # v0.1.0",
        f"    {USES}@{SHA[:39]} # v0.1.0",
        f"    {USES}@main # v0.1.0",
        f"    {USES}@{SHA}\t# v0.1.0",
        f"    GrooveMap-Music/Automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        f'    uses: "groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0"',
        f"    uses: 'groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA}'",
        f"    {{uses: groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0}}",
        f"    uses: &pin groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        f"    ? {USES}@{SHA} # v0.1.0",
        f"    # see {USES}@{SHA}",
        f"    run: echo {USES}@{SHA}",
        '    "uses": ./.github/workflows/x.yml',
        "    {uses: ./.github/workflows/x.yml}",
        "    uses: &anchor ./.github/workflows/x.yml",
        "    uses: *anchor",
        "    'uses': ./.github/workflows/x.yml",
        "    uses:",
        "    ? uses",
    ],
)
def test_malformed_or_hidden_references_are_errors(line: str) -> None:
    with pytest.raises(pin_check.PinError):
        pin_check.parse_workflow("ci.yml", f"jobs:\n  required:\n{line}\n")


@pytest.mark.parametrize("text", [GOOD.replace("jobs:", "jobs:\\"), GOOD.replace("\n", "\r\n"), GOOD.replace("jobs:\n", "jobs:\r")])
def test_backslash_and_carriage_return_are_errors(text: str) -> None:
    with pytest.raises(pin_check.PinError):
        pin_check.parse_workflow("ci.yml", text)


def test_bare_carriage_return_in_a_file_is_rejected_on_the_file_reading_path(tmp_path: Path) -> None:
    workflows = tmp_path / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "a.yml").write_bytes(GOOD.replace("jobs:\n", "jobs:\r").encode("utf-8"))
    with pytest.raises(pin_check.PinError, match="carriage returns"):
        pin_check.collect(tmp_path)


def test_file_that_is_not_utf8_still_fails(tmp_path: Path) -> None:
    workflows = tmp_path / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "a.yml").write_bytes(GOOD.encode("utf-8") + b"# \xff\n")
    with pytest.raises(UnicodeDecodeError):
        pin_check.collect(tmp_path)


def test_backslash_in_a_run_block_is_rejected_too() -> None:
    with pytest.raises(pin_check.PinError, match="backslash"):
        pin_check.parse_workflow("ci.yml", "    run: |\n      echo a \\\n      b\n")


def test_ordinary_uses_lines_are_fine() -> None:
    text = "    steps:\n      - uses: actions/checkout@" + "a" * 40 + " # v7.0.1\n      - uses: ./local\n"
    assert pin_check.parse_workflow("ci.yml", text) == []


def test_every_pin_in_this_repository_is_well_formed() -> None:
    root = Path(__file__).parent.parent
    assert {pin.workflow for pin in pin_check.collect(root)} == {"reusable-ci.yml", "reusable-release.yml"}


def test_print_requires_exactly_one_pin(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    workflows = tmp_path / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "a.yml").write_text(GOOD)
    assert pin_check.main(["--root", str(tmp_path), "--print", "reusable-ci.yml"]) == 0
    assert capsys.readouterr().out.strip() == SHA
    (workflows / "b.yml").write_text(GOOD.replace(SHA, OTHER))
    assert pin_check.main(["--root", str(tmp_path), "--print", "reusable-ci.yml"]) == 2


def test_remote_mode_uses_the_tag_refs_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    workflows = tmp_path / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "a.yml").write_text(GOOD)
    asked: list[str] = []
    monkeypatch.setattr(pin_check, "ls_remote", lambda tag: asked.append(tag) or ANNOTATED)
    assert pin_check.main(["--root", str(tmp_path), "--remote"]) == 0
    assert asked == ["v0.1.0"]
    monkeypatch.setattr(pin_check, "ls_remote", lambda _tag: "")
    assert pin_check.main(["--root", str(tmp_path), "--remote"]) == 2
