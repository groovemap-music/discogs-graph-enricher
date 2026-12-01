# Release compliance

`just --summary` lists the repository-owned recipe surface. `just source-check` runs
the locked Ruff formatting and lint capabilities plus promoted-contract validation.
`just check` adds types, tests and coverage, immutable automation, package construction
and installation, MIT metadata, the narrowly named secret scan, and a version-bump
preview. `just audit` performs the network-backed Python vulnerability audit.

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
