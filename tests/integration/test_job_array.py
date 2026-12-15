#
# horus-slurm
# Copyright (c) 2026 Temple Compute
#
# MIT License
#
"""
A map's tasks queued as one job array on the docker cluster.
"""

import asyncio
import signal
from collections.abc import AsyncGenerator, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from horus_runtime.core.task.exceptions import TaskExecutionError

from horus_slurm.record import STDERR_FILE, STDOUT_FILE
from horus_slurm.target.slurm import SlurmTarget

from .conftest import ExecInner, _launch, _Task, poll_until, sh, wait_for


@pytest.fixture
async def map_target(
    itest_dir: Path,
) -> AsyncGenerator[Callable[..., SlurmTarget]]:
    """
    Build a map's target that took *count* tasks, *limit* at once. The
    user's jobs are cancelled afterwards.
    """
    inner = ExecInner(working_directory=str(itest_dir))

    def make(count: int, limit: int, **fields: Any) -> SlurmTarget:
        defaults: dict[str, Any] = {"cpus_per_task": 1, "mem": "100M"}
        target = SlurmTarget(
            inner=inner,
            working_directory=str(itest_dir),
            **(defaults | fields),
        )
        target.bind(_Task(str(itest_dir / "map"), id="dock"))  # type: ignore[arg-type]
        assert target.fan_out(count, limit)
        return target

    yield make
    proc = await inner.run_command_sync("scancel --me")
    await proc.wait()

    async def queue_empty() -> bool:
        proc = await inner.run_command_sync("squeue --me -h")
        out, _err = await proc.communicate()
        return proc.returncode == 0 and not out.strip()

    await wait_for(queue_empty, 60)


async def _launch_all(
    target: SlurmTarget, root: Path, cmds: dict[str, str]
) -> dict[str, tuple[SlurmTarget, Any]]:
    """Launch each named command on its own copy of *target*, together."""
    clones = {name: target.idle_copy() for name in cmds}
    handles = await asyncio.gather(
        *(_launch(clones[name], root, name, cmd) for name, cmd in cmds.items())
    )
    return {
        name: (clones[name], handle)
        for name, handle in zip(cmds, handles, strict=True)
    }


def _most_at_once(rows: list[tuple[datetime, datetime]]) -> int:
    """The most intervals that overlap at any moment."""
    events = sorted(
        [(start, 1) for start, _end in rows]
        + [(end, -1) for _start, end in rows]
    )
    running = most = 0
    for _at, step in events:
        running += step
        most = max(most, running)
    return most


@pytest.mark.integration
async def test_one_array_runs_every_task_within_its_limit(
    map_target: Callable[..., SlurmTarget], itest_dir: Path
) -> None:
    """
    Four tasks are one ``--array=0-3%2``: never more than two run, each
    ends with its own exit code and writes its own logs.
    """
    target = map_target(4, 2, time_limit="00:02:00")
    cmds = {
        "a": "sleep 4; echo ok-a",
        "b": "sleep 4; exit 3",
        "c": "sleep 4; echo ok-c",
        "d": "sleep 4; echo ok-d",
    }

    tasks = await _launch_all(target, itest_dir, cmds)

    arrays = {(h.extra or {})["array"] for _t, h in tasks.values()}
    assert len(arrays) == 1
    codes = await asyncio.gather(
        *(poll_until(t, h, 120) for t, h in tasks.values())
    )
    assert dict(zip(tasks, codes, strict=True)) == {
        "a": 0,
        "b": 3,
        "c": 0,
        "d": 0,
    }
    assert (itest_dir / "a" / "side-artifacts" / STDOUT_FILE).read_text() == (
        "ok-a\n"
    )
    (array,) = arrays
    rc, out, err = await sh(
        target, f"sacct -n -X -P -j {array} -o JobID,Start,End"
    )
    assert rc == 0, err
    rows = [line.split("|") for line in out.split()]
    assert len(rows) == 4
    assert (
        _most_at_once(
            [
                (datetime.fromisoformat(start), datetime.fromisoformat(end))
                for _id, start, end in rows
            ]
        )
        <= 2
    )


@pytest.mark.integration
async def test_an_element_at_its_time_limit_fails_alone(
    map_target: Callable[..., SlurmTarget], itest_dir: Path
) -> None:
    """
    Each element has its own ``--time``: the slow one stops at its limit
    and says so, the quick one completes.
    """
    target = map_target(2, 2, time_limit="00:01:00")

    tasks = await _launch_all(
        target, itest_dir, {"slow": "sleep 600", "quick": "echo hi"}
    )

    quick, quick_handle = tasks["quick"]
    assert await poll_until(quick, quick_handle, 60) == 0
    slow, slow_handle = tasks["slow"]
    with pytest.raises(TaskExecutionError, match="time limit"):
        await poll_until(slow, slow_handle, 240)
    stderr = (itest_dir / "slow" / "side-artifacts" / STDERR_FILE).read_text()
    assert "DUE TO TIME LIMIT" in stderr


@pytest.mark.integration
async def test_a_cancel_stops_only_its_element(
    map_target: Callable[..., SlurmTarget], itest_dir: Path
) -> None:
    """A waiting element cancelled; the others still run."""
    target = map_target(3, 1, time_limit="00:02:00")

    tasks = await _launch_all(
        target,
        itest_dir,
        # Long enough that c is still there whichever element it is.
        {"a": "sleep 8", "b": "sleep 2", "c": "sleep 8"},
    )

    c, c_handle = tasks["c"]
    await c.send_signal(c_handle, signal.SIGTERM)
    assert await poll_until(c, c_handle, 60) == 1
    for name in ("a", "b"):
        clone, handle = tasks[name]
        assert await poll_until(clone, handle, 120) == 0
