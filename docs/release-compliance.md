# Release compliance

`just --summary` lists the repository-owned recipe surface. `just source-check` runs
the locked Ruff formatting and lint capabilities plus promoted-contract validation.
`just check` adds types, tests and coverage, immutable automation, package construction
and installation, MIT metadata, the narrowly named secret scan, and a version-bump
preview. `just audit` performs the network-backed Python vulnerability audit.

Publication hygiene is the `hygiene` extension recipe from automation's interface guide, extended
with the pin guard below. `just setup` fetches the publication-hygiene script that CI runs, at the commit
`ci.yml` pins `reusable-ci.yml` to. `just check` runs it offline over the worktree and every
commit not on `origin/main`. After a pin change, run `just setup` again; until then the recipe
exits `2`.

Every `groovemap-music/automation` reference in `.github/workflows` must read exactly
`@<40 lowercase hex> # vX.Y.Z`, which is the shape Dependabot maintains. `scripts/check_automation_pin.py`
enforces it and fails closed on anything that could hide a reference (backslashes, carriage returns,
quoted, flow, anchored or complex-key `uses`). `just hygiene --fetch` first asks the automation
repository's own tag refs (`git ls-remote` on `refs/tags/vX.Y.Z` and its `^{}` peel) which commit the tag
names, fails unless that is the pinned SHA, and only then fetches that SHA. The SHA is never resolved
directly, because that would also accept a fork commit. `just check` stays offline and checks only the shape.

The CI job `Automation pin` in `ci.yml` runs the same verifier with `--remote` over every pin, with
`contents: read`, no secrets and no setup actions. **Operator action:** add `Automation pin` to the
required status checks in the repository ruleset. A workflow cannot enforce this itself.
`.github/CODEOWNERS` is `* @SimplicityGuy`, so it already covers `.github/workflows/` and the verifier.

`just image` builds `discogs-graph-enricher:local`. `just prepare-runtime-wheel` stages the project
wheel in `.build/project` and a hashed export of `uv.lock` in `.build/requirements.txt`; the image installs
only those prebuilt wheels, so no build backend is fetched inside the image. It then verifies the installed service
import and the numeric non-root runtime identity, and `just image-deps-check` verifies that the
image holds exactly the distributions `uv.lock` pins. `just release-dry-run` produces local checksums,
an SBOM, third-party notices, and provenance without creating a tag, upload, release, or
repository setting.

Ordinary and Dependabot-authored pull requests run the same required CI job graph. Releases are
tag-only, and no Renovate workflow is active. Publication additionally requires sanitized
reachable history, a reviewed green commit, successful hosted CI, and explicit operator
approval. Visibility, tags, packages, images, and releases remain separate gates.
