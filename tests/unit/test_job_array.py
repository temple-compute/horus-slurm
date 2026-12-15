#
# horus-slurm
# Copyright (c) 2026 Temple Compute
#
# MIT License
#
"""
A map's tasks queued as one Slurm job array.
"""

import asyncio
import shlex
from pathlib import Path

import pytest
from horus_runtime.core.target.channel import JobHandle
from horus_runtime.core.task.exceptions import TaskExecutionError

from horus_slurm.record import STDERR_FILE
from horus_slurm.target import slurm as slurm_mod
from horus_slurm.target.slurm import ARRAY_DIR, SlurmTarget

from .conftest import FakeInner, FakeProcess


class _Task:
    """The only things the target needs from a task."""

    def __init__(self, working_dir: str, id: str) -> None:
        self.id = id
        self.working_dir = working_dir
        self.resources = None

    @property
    def side_artifacts_dir(self) -> str:
        """Mirrors ``BaseTask.side_artifacts_dir``."""
        return f"{self.working_dir}/side-artifacts"


def _map_target(inner: FakeInner, count: int, limit: int) -> SlurmTarget:
    """A map's target, bound to the map, that took *count* tasks."""
    target = SlurmTarget(
        inner=inner, working_directory=inner.working_directory
    )
    target.bind(_Task(inner.working_directory, "dock"))  # type: ignore[arg-type]
    assert target.fan_out(count, limit)
    return target


async def _launch(target: SlurmTarget, tmp_path: Path, slot: str) -> JobHandle:
    """Launch clone *slot* of the map on a copy of its *target*."""
    clone = target.idle_copy()
    work = tmp_path / f"dock[{slot}]"
    clone.bind(_Task(str(work), f"dock[{slot}]"))  # type: ignore[arg-type]
    return await clone.launch(
        f"echo {slot}", cwd=str(work), env=None, job_dir=str(work / "job")
    )


def _array_dirs(tmp_path: Path) -> list[Path]:
    return sorted((tmp_path / ARRAY_DIR).iterdir())


@pytest.mark.unit
class TestFanOut:
    """Which targets take a map's tasks as an array."""

    def test_a_plain_target_takes_it(self, inner: FakeInner) -> None:
        """Arrays are the default for a map on a plain target."""
        target = SlurmTarget(inner=inner)
        assert target.fan_out(3, 2)

    def test_switched_off(self, inner: FakeInner) -> None:
        """``job_array: false`` keeps one job per task."""
        assert not SlurmTarget(inner=inner, job_array=False).fan_out(3, 2)

    def test_not_a_named_target(self, inner: FakeInner) -> None:
        """A named target's tasks are steps of one allocation."""
        target = SlurmTarget(inner=inner)
        target._ref = "pool"
        assert not target.fan_out(3, 2)


@pytest.mark.unit
class TestSubmission:
    """One sbatch for the whole map."""

    async def test_every_task_is_one_element_of_one_array(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """
        Three tasks, one ``sbatch --array=0-2%2``; each gets its own element
        id, its script runs as that element and its logs are linked.
        """
        inner.runs("bash ")
        target = _map_target(inner, 3, 2)

        handles = await asyncio.gather(
            *(_launch(target, tmp_path, s) for s in ("0", "1", "2"))
        )

        assert len(inner.commands_starting("sbatch")) == 1
        ids = sorted((h.extra or {})["job_id"] for h in handles)
        assert ids == ["12345_0", "12345_1", "12345_2"]
        assert {(h.extra or {})["array"] for h in handles} == {"12345"}
        (root,) = _array_dirs(tmp_path)
        script = (root / "array.sh").read_text()
        assert "#SBATCH --array=0-2%2\n" in script
        assert "#SBATCH --job-name=horus-dock\n" in script
        assert f"#SBATCH --output={root}/%a.out\n" in script
        assert "#SBATCH --cpus-per-task=1\n" in script
        for handle in handles:
            index = (handle.extra or {})["job_id"].split("_")[1]
            job_sh = shlex.quote(f"{handle.job_dir}/job.sh")
            assert f"{index}) exec bash {job_sh} ;;" in script
            work = Path(handle.job_dir).parent
            assert (root / f"{index}.err").readlink() == (
                work / "side-artifacts" / STDERR_FILE
            )
            assert (work / ".horus_slurm_job_id").read_text() == (
                (handle.extra or {})["job_id"]
            )

    async def test_no_limit(self, inner: FakeInner, tmp_path: Path) -> None:
        """``max_concurrency: 0`` leaves the array unthrottled."""
        inner.runs("bash ")
        target = _map_target(inner, 1, 0)

        await _launch(target, tmp_path, "0")

        (root,) = _array_dirs(tmp_path)
        assert "#SBATCH --array=0-0\n" in (root / "array.sh").read_text()

    async def test_tasks_that_never_come_do_not_hold_the_rest(
        self,
        inner: FakeInner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """
        A task the cache skips never launches: the others go out once no
        more came for the window.
        """
        monkeypatch.setattr(slurm_mod, "ARRAY_WINDOW_S", 0.05)
        inner.runs("bash ")
        target = _map_target(inner, 5, 4)

        handles = await asyncio.gather(
            *(_launch(target, tmp_path, s) for s in ("0", "1"))
        )

        assert len(inner.commands_starting("sbatch")) == 1
        assert (
            "#SBATCH --array=0-1%4\n"
            in (_array_dirs(tmp_path)[0] / "array.sh").read_text()
        )
        assert len(handles) == 2

    async def test_a_late_task_goes_out_in_its_own_array(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """A retried task comes after its array went out."""
        inner.runs("bash ")
        target = _map_target(inner, 1, 4)
        await _launch(target, tmp_path, "0")

        retry = await _launch(target, tmp_path, "0")

        assert len(inner.commands_starting("sbatch")) == 2
        assert (retry.extra or {})["job_id"] == "12345_0"
        assert len(_array_dirs(tmp_path)) == 2

    async def test_a_failed_sbatch_fails_every_task(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """Each task raises the submission error."""
        inner.runs("bash ").responds(
            sbatch=FakeProcess(
                stderr=b"Requested time limit is invalid", returncode=1
            ),
            sinfo=FakeProcess(stdout=b"debug*|1:00:00|2:00:00\n"),
        )
        target = _map_target(inner, 2, 2)

        results = await asyncio.gather(
            *(_launch(target, tmp_path, s) for s in ("0", "1")),
            return_exceptions=True,
        )

        assert all(isinstance(r, TaskExecutionError) for r in results)
        assert all("sbatch submission failed" in str(r) for r in results)

    async def test_a_cancelled_task_leaves_the_array(
        self,
        inner: FakeInner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A task cancelled before the array went out is not in it."""
        monkeypatch.setattr(slurm_mod, "ARRAY_WINDOW_S", 0.05)
        inner.runs("bash ")
        target = _map_target(inner, 3, 2)
        doomed = asyncio.ensure_future(_launch(target, tmp_path, "0"))
        await asyncio.sleep(0.01)
        doomed.cancel()

        kept = await _launch(target, tmp_path, "1")

        with pytest.raises(asyncio.CancelledError):
            await doomed
        assert (kept.extra or {})["job_id"] == "12345_0"
        script = (_array_dirs(tmp_path)[0] / "array.sh").read_text()
        assert "#SBATCH --array=0-0%2\n" in script
        assert "dock[0]" not in script


@pytest.mark.unit
class TestPoll:
    """The array's elements, read together."""

    async def test_one_squeue_serves_every_element(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """
        One read of the array per interval; a waiting element is not
        checked for an exit code, a running one is, a gone one is gone.
        """
        inner.runs("bash ").responds(
            squeue=FakeProcess(
                stdout=b"12345_0|RUNNING|node1|debug\n"
                b"12345_1|PENDING|(JobArrayTaskLimit)|debug\n"
            ),
        )
        target = _map_target(inner, 3, 1)
        handles = await asyncio.gather(
            *(_launch(target, tmp_path, s) for s in ("0", "1", "2"))
        )
        by_id = {(h.extra or {})["job_id"]: h for h in handles}
        clones = {
            job_id: target.idle_copy() for job_id in ("12345_0", "12345_1")
        }
        running = Path(by_id["12345_0"].job_dir) / "exit_code"
        running.write_text("0\n")
        waiting = Path(by_id["12345_1"].job_dir) / "exit_code"
        waiting.write_text("0\n")

        codes = [await clones[job_id].poll(by_id[job_id]) for job_id in clones]

        assert codes == [0, None]
        squeues = inner.commands_starting("squeue")
        assert squeues == ['squeue -h -r -j 12345 -o "%i|%T|%R|%P"']
        queue = await target._queue_state(by_id["12345_2"])
        assert queue is not None and queue.gone

    async def test_a_failed_read_is_not_gone(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """A squeue hiccup must not fail the array's tasks."""
        inner.runs("bash ").responds(squeue=FakeProcess(returncode=1))
        target = _map_target(inner, 1, 1)
        handle = await _launch(target, tmp_path, "0")

        assert await target._queue_state(handle) is None

    async def test_a_purged_array_is_gone(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """Slurm forgets an array once all of it ended: every task is gone."""
        inner.runs("bash ").responds(
            squeue=FakeProcess(
                stderr=b"slurm_load_jobs error: Invalid job id specified",
                returncode=1,
            )
        )
        target = _map_target(inner, 1, 1)
        handle = await _launch(target, tmp_path, "0")

        queue = await target._queue_state(handle)
        assert queue is not None and queue.gone

    async def test_a_cancel_reaches_only_its_element(
        self, inner: FakeInner, tmp_path: Path
    ) -> None:
        """Scancel names the element, not the whole array."""
        inner.runs("bash ")
        target = _map_target(inner, 2, 1)
        handles = await asyncio.gather(
            *(_launch(target, tmp_path, s) for s in ("0", "1"))
        )

        await target.idle_copy().send_signal(handles[1], 15)

        job_id = (handles[1].extra or {})["job_id"]
        assert inner.commands_starting("scancel") == [f"scancel {job_id}"]
