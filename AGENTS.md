# Agent instructions

Read docs/design.md and docs/plans/ before working.

## Public-information rule

Because the repo is public, everything in it — code, tests, fixtures, docs, commit
messages, issues — may draw only on public sources:

- Runpod's public docs, the public OpenAPI spec (fetched, not committed), and public repos
  (`runpod/runpod-python`, `runpod/runpodctl`), plus behavior observed by the conformance
  harness against the public API.
- **Not allowed:** Runpod's internal repos, internal
  hostnames, internal service names, warehouse data, Slack or Linear content, real
  endpoint/template/user ids, API keys, or behavior known only from inside Runpod.

The builder works in an environment that can read internal repos; it must not consult
them for this project. Where public sources are silent, the emulator follows the
conformance observations or documents the gap. This design doc is copied into the repo
with this section intact and with no internal references.

## Tooling

- `uv` for everything (`uv sync`, `uv run pytest`); never pip. Dependencies live in
  `pyproject.toml`.
- `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`.
- Conventional commits.
