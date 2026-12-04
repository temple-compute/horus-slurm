# horus-slurm

[![Python 3.13+](https://img.shields.io/badge/python-3.13%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## Overview

Slurm target for the Horus Runtime.

WIP

`SlurmTarget.inner` is the target that reaches the login node: `LocalTarget()` by
default (the orchestrator runs on the login node), or an `SSHTarget`. On a host that
runs workflows written by others, set `HORUS_SLURM_ALLOW_LOCAL_INNER=false`: a local
`inner`, set or defaulted, is then refused.

A job Slurm stops at its time limit, out of memory or by preemption fails with that
reason instead of exit code 1, so a map's `drop_exit_codes` no longer drops it. A
node failure fails the task as a lost target, which is re-run on a new machine.

---

## Development

### Requirements

- Python ≥ 3.13
- `horus-runtime` ≥ 0.1.1 (install from source or PyPI)
- [uv](https://docs.astral.sh/uv/) for managing the virtual environment and dependencies

### Setup

```bash
# Install dependencies (creates .venv automatically)
uv sync

# Install pre-commit hooks
uv run pre-commit install
```

### Common commands

| Command | Description |
|---|---|
| `make test` | Run the full test suite with coverage |
| `make lint` | ruff + mypy |
| `make format` | Auto-fix with ruff |
| `make type-check` | mypy only |
| `make babel-extract` | Update `messages.pot` |
| `make babel-add LANG=es` | Add a new language |
| `make babel-check` | Verify all strings are translated |
| `make clean` | Remove build artefacts and caches |

### Releasing

Releases use calendar versions, the same scheme as tc-os: the first
release of a day is tagged `vYYYY.M.D` (today in UTC, no zero padding), and
later ones that day `vYYYY.M.D.1`, `.2` and so on (`v2026.12.4`, then
`v2026.12.4.1`). The package version is the tag without the `v`, so
`2026.12.4`. Older `v0.x` releases stay as they are, and calendar
versions sort above them.

Merging to `main` never releases. To cut one by hand:

```bash
make release ARGS=--dry-run   # print the next tag only
make release                  # signed tag on origin/main, push, GitHub release
```

Publishing the GitHub release runs the Release workflow, which rejects any
tag that is not `vYYYY.M.D` or `vYYYY.M.D.N` and uploads the package to PyPI.

---

## License

MIT — see [LICENSE](LICENSE).
