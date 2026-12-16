#
# horus-slurm
# Copyright (c) 2026 Temple Compute
#
# MIT License
#
"""
A lost login node on the docker cluster: polls wait it out, and a resumed run
watches the job the lost run left behind.
"""

from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any, ClassVar

import pytest
from horus_runtime.core.target.channel import ChannelProcess, JobHandle
from horus_runtime.core.task.exceptions import TaskExecutionError
from pydantic import PrivateAttr

from horus_slurm.target import slurm as slurm_mod
from horus_slurm.target.slurm import SlurmTarget

from .conftest import ExecInner, _Task, job_state, poll_until, sh, wait_for


class DroppingExec(ExecInner):
    """The login container, behind a link that can be cut."""

    add_to_registry: ClassVar[bool] = False

    _down: bool = PrivateAttr(default=False)

    def cut(self, down: bool = True) -> None:
        """Cut the link, or bring it back."""
        self._down = down

    def _check(self) -> None:
        if self._down:
            error = TaskExecutionError("SSH connection to 'login' failed")
            error.__cause__ = OSError(113, "No route to host")
            raise error

    async def run_command_sync(
        self,
        cmd: str,
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
    ) -> ChannelProcess:
        """Fail like horus-ssh while the link is cut."""
        self._check()
        return await super().run_command_sync(cmd, cwd=cwd, env=env)

    async def path_exists(self, path: str) -> bool:
        """Fail like horus-ssh while the link is cut."""
        self._check()
        return await super().path_exists(path)


@pytest.fixture
async def link(
    itest_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[DroppingExec]:
    """The transport; the user's jobs are cancelled afterwards."""
    monkeypatch.setattr(slurm_mod, "RECONNECT_PAUSE_S", 0.5)
    inner = DroppingExec(working_directory=str(itest_dir))
    yield inner
    inner.cut(False)
    proc = await inner.run_command_sync("scancel --me")
    await proc.wait()

    async def queue_empty() -> bool:
        proc = await inner.run_command_sync("squeue --me -h")
        out, _err = await proc.communicate()
        return proc.returncode == 0 and not out.strip()

    await wait_for(queue_empty, 60)


def _on(inner: DroppingExec, root: Path, execution: str) -> SlurmTarget:
    """A target running one execution of task ``t`` under *root*."""
    target = SlurmTarget(
        inner=inner,
        working_directory=str(root),
        cpus_per_task=1,
        mem="100M",
        time_limit="00:05:00",
    )
    work = root / ".horus_tasks" / "t" / execution
    work.mkdir(parents=True)
    target.bind(_Task(str(work), id="t"))  # type: ignore[arg-type]
    return target


async def _launch(target: SlurmTarget, cmd: str) -> JobHandle:
    task: Any = target._task
    return await target.launch(
        cmd,
        cwd=task.working_dir,
        env=None,
        job_dir=f"{task.working_dir}/.horus_job/0000aaaa",
    )


async def _running(target: SlurmTarget, job: str) -> None:
    async def running() -> bool:
        return await job_state(target, job) == "RUNNING"

    await wait_for(running, 60)


@pytest.mark.integration
async def test_poll_waits_out_a_dropped_link(
    link: DroppingExec, itest_dir: Path
) -> None:
    """The job ends while the link is down; the task still gets its code."""
    target = _on(link, itest_dir, "a")
    handle = await _launch(target, "sleep 6; echo done")
    job = (handle.extra or {})["job_id"]
    await _running(target, job)

    link.cut()
    assert await target.poll(handle) is None
    marker = Path(handle.job_dir, "exit_code")
    await wait_for(marker.exists, 30)
    assert await target.poll(handle) is None

    link.cut(False)
    assert await poll_until(target, handle, 30) == 0
    assert (await target.read_output(handle))[0] == b"done\n"


@pytest.mark.integration
async def test_resume_watches_the_job_still_running(
    link: DroppingExec, itest_dir: Path
) -> None:
    """No second job: the resumed run waits on the one already running."""
    result = itest_dir / "result.txt"
    lost = _on(link, itest_dir, "old")
    await lost.reattach("F", resume=False)
    first = await _launch(lost, f"sleep 8; echo out > {result}")
    job = (first.extra or {})["job_id"]
    await _running(lost, job)

    resumed = _on(link, itest_dir, "new")
    assert await resumed.reattach("F", resume=True)
    handle = await _launch(resumed, "never submitted")

    assert (handle.extra or {})["job_id"] == job
    _rc, out, _err = await sh(resumed, "squeue --me -h -o %i")
    assert out.split() == [job]
    assert await poll_until(resumed, handle, 60) == 0
    assert result.read_text() == "out\n"


@pytest.mark.integration
async def test_resume_takes_a_job_that_ended_unwatched(
    link: DroppingExec, itest_dir: Path
) -> None:
    """
    Long gone from squeue (MinJobAge=5): its exit_code file still counts.
    """
    lost = _on(link, itest_dir, "old")
    await lost.reattach("F", resume=False)
    first = await _launch(lost, "true")
    job = (first.extra or {})["job_id"]
    await wait_for(Path(first.job_dir, "exit_code").exists, 60)

    async def purged() -> bool:
        rc, out, _err = await sh(lost, f"squeue -h -j {job}")
        return rc != 0 or not out.strip()

    await wait_for(purged, 60)

    resumed = _on(link, itest_dir, "new")
    assert await resumed.reattach("F", resume=True)
    handle = await _launch(resumed, "never submitted")
    assert await resumed.poll(handle) == 0
