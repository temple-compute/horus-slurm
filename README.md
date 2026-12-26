# horus-slurm

**Run Horus workflow tasks as Slurm jobs.**

[![PyPI](https://img.shields.io/pypi/v/horus-slurm?color=blue)](https://pypi.org/project/horus-slurm/)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

The Slurm target for [Horus Runtime](https://github.com/temple-compute/horus-runtime).
Set a task's `target` to `kind: slurm` and Horus submits it with `sbatch`, follows the
job in the queue, streams its output and cancels it with `scancel` when the run is
cancelled. The rest of the workflow stays as it is.

## Quickstart

On the cluster's login node:

```bash
uv add horus-runtime horus-slurm     # or: pip install horus-runtime horus-slurm
```

Save this as `workflow.yaml`:

```yaml
name: slurm_example
kind: horus_workflow

tasks:
  - id: hello
    name: Hello from a compute node
    kind: horus_task
    runtime:
      kind: command
      command: "hostname > $out"
    executor:
      kind: shell
    target:
      kind: slurm
      inner:
        kind: local # horus runs on the login node
      partition: debug # <- your partition
      cpus_per_task: 4
      mem: 8G
      time_limit: "00:10:00"
    outputs:
      - id: out
        kind: file
        path: hostname.txt
```

Run it:

```bash
horus run workflow.yaml
```

## Target options

| Field | sbatch flag |
| --- | --- |
| `partition`, `account`, `qos` | `--partition`, `--account`, `--qos` |
| `nodes`, `ntasks`, `cpus_per_task` | `--nodes`, `--ntasks`, `--cpus-per-task` |
| `mem` | `--mem` (with a unit, e.g. `8G`) |
| `time_limit` | `--time` |
| `gres` | `--gres` (e.g. `gpu:1`) |
| `extra_sbatch_args` | anything else, e.g. `["--constraint=a100"]` |

A task's portable `resources` (`cpus`, `gpus`, `memory_gb`, `walltime`) fill
`cpus_per_task`, `gres`, `mem` and `time_limit` when the target leaves them unset, so
the same workflow runs on a laptop and on the cluster.

Ready-to-run workflows with Slurm targets: [Pantheon](https://github.com/temple-compute/pantheon)
and the [Horus library](https://os.templecompute.com/library?utm_source=github&utm_medium=readme&utm_content=horus_slurm).

`SlurmTarget.inner` is the target that reaches the login node: `LocalTarget()` by
default (the orchestrator runs on the login node), or an `SSHTarget`. On a host that
runs workflows written by others, set `HORUS_SLURM_ALLOW_LOCAL_INNER=false`: a local
`inner`, set or defaulted, is then refused.

A job Slurm stops at its time limit, out of memory or by preemption fails with that
reason instead of exit code 1, so a map's `drop_exit_codes` no longer drops it. A
node failure fails the task as a lost target, which is re-run on a new machine.

A lost connection to the login node does not fail a running task: the job keeps
going, and polls try again for up to `reconnect_timeout` seconds (an hour). A host
that resumes a failed run in its old directory calls `reattach(fingerprint,
resume=True)` before the task runs. The task then watches the job the failed run lost
track of, if it is still queued or exited 0 and ran the same fingerprint, instead of
submitting it again.

### Maps run as one job array

A `horus_map` on a Slurm target submits all its items at once as one job array,
with the map's `max_concurrency` as the throttle:

```yaml
  - id: dock
    kind: horus_map
    over: { input_id: shards, as: shard }
    max_concurrency: 4 # -> sbatch --array=0-144%4 for 145 shards
    retry: { max: 2 } # each failed element runs again on its own
    target:
      kind: slurm
      partition: cpu
      cpus_per_task: 8
      time_limit: "04:00:00" # per element, not for the whole map
```

- Every element gets the full `time_limit`. One that hits it fails alone, with
  the limit and how long it ran. The others keep going.
- Each element reports its own state, logs and exit code, under its id
  (`12345_7`). A retry or a re-run sends only the failed items, as a new
  array.
- The map completes when every element has ended.
- `max_concurrency` left unset means 8. `0` means no throttle.
- Set `job_array: false` to submit one job per item. A target named under
  `targets:` (one allocation, tasks as steps) and a strict agent keep one job
  per task.

---

## Development

### Requirements

- Python ≥ 3.13
- `horus-runtime` (installed as a dependency)
- [uv](https://docs.astral.sh/uv/) for managing the virtual environment and dependencies

### Setup

```bash
# Install dependencies (creates .venv automatically)
uv sync

# Needed by the probe tests and mypy (private repository)
uv pip install "git+https://github.com/temple-compute/horus-resource-monitor"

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
