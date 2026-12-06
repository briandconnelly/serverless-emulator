# Agent instructions

Read docs/design.md and docs/plans/ before working.

## Public-information rule

Because the repo is public, everything in it — code, tests, fixtures, docs, commit
messages, issues — may draw only on public sources:

- Runpod's public docs, the public OpenAPI spec (fetched, not committed), and public repos
  (`runpod/runpod-python`, `runpod/runpodctl`), plus behavior observed by the conformance
  harness against the public API.
- **Not allowed:** Runpod's internal repos, internal hostnames, internal service names,
  internal data-warehouse, chat, or issue-tracker content, real endpoint/template/user
  ids, API keys, or behavior known only from inside Runpod.

The builder works in an environment that can read internal repos; it must not consult
them for this project. Where public sources are silent, the emulator follows the
conformance observations or documents the gap.

## Tooling

- `uv` for everything (`uv sync`, `uv run pytest`); never pip. Dependencies live in
  `pyproject.toml`.
- `uv run prek install --hook-type pre-commit --hook-type pre-push` once per clone.
  `uv run prek run --all-files` runs the hooks in `prek.toml` (ruff, ty, actionlint,
  zizmor, the `uv.lock` check, file hygiene), the same ones CI runs; pytest runs on push.
- Conventional commits.
