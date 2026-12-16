#
# horus-slurm
# Copyright (c) 2026 Temple Compute
#
# MIT License
#
"""
Unit tests for a lost login node: polls wait it out, and a resumed run
watches the job the lost run left behind instead of submitting it again.
"""

import signal
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from horus_runtime.core.target.channel import JobHandle
from horus_runtime.core.task.exceptions import (
    TargetLostError,
    TaskExecutionError,
)
from horus_runtime.logging import horus_logger
from pydantic import PrivateAttr

from horus_slurm.record import (
    RECORD_FILE,
    STDOUT_FILE,
    SlurmJobRecord,
    StateChange,
)
from horus_slurm.target import slurm as slurm_mod
from horus_slurm.target.slurm import JOB_ID_FILE, SlurmTarget, _link_lost

from .conftest import FakeInner, FakeProcess
from .test_slurm_target import _bind, _read_record, _Task


class ConnectionLost(Exception):  # noqa: N818 - asyncssh's name
    """Stands in for asyncssh's error of the same name."""


class DisconnectError(Exception):
    """Stands in for asyncssh's base for a refused login."""


class PermissionDenied(DisconnectError):  # noqa: N818 - asyncssh's name
    """Stands in for asyncssh's refused login."""


class SFTPNoConnection(Exception):  # noqa: N818 - asyncssh's name
    """Stands in for asyncssh's SFTP call on a dead connection."""


def _dropped() -> TaskExecutionError:
    """What horus-ssh raises when the login node is out of reach."""
    try:
        raise OSError(113, "No route to host")
    except OSError as exc:
        error = TaskExecutionError("SSH connection to 'login' failed")
        error.__cause__ = exc
        return error


class DroppingInner(FakeInner):
    """A transport whose link to the login node can be cut."""

    _down: bool = PrivateAttr(default=False)
    _raw: bool = PrivateAttr(default=False)

    def cut(self, down: bool = True, *, raw: bool = False) -> "DroppingInner":
        """
        Cut the link, or bring it back. *raw*: fail with asyncssh's own
        error, as a command the link dies under does.
        """
        self._down, self._raw = down, raw
        return self

    def _check(self) -> None:
        if self._down:
            raise ConnectionLost("closed") if self._raw else _dropped()

    async def run_command_sync(self, cmd: str, **kwargs: Any) -> Any:
        """Fail like horus-ssh while the link is cut."""
        self._check()
        return await super().run_command_sync(cmd, **kwargs)

    async def path_exists(self, path: str) -> bool:
        """Fail like horus-ssh while the link is cut."""
        self._check()
        return await super().path_exists(path)

    async def list_dir(self, path: str) -> Any:
        """Fail like horus-ssh while the link is cut."""
        self._check()
        return await super().list_dir(path)


class RefusingInner(FakeInner):
    """A transport whose login node refuses the login."""

    async def run_command_sync(self, cmd: str, **kwargs: Any) -> Any:  # noqa: ARG002
        """Fail like horus-ssh on a refused key."""
        error = TaskExecutionError("SSH connection to 'login' failed")
        error.__cause__ = PermissionDenied("bad key")
        raise error


@pytest.fixture(autouse=True)
def _no_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests never wait between reconnect tries."""
    monkeypatch.setattr(slurm_mod, "RECONNECT_PAUSE_S", 0.0)


@pytest.fixture
def warnings() -> Iterator[list[str]]:
    """The warnings logged during a test."""
    messages: list[str] = []
    sink = horus_logger.log.add(
        lambda m: messages.append(m.record["message"]), level="WARNING"
    )
    yield messages
    horus_logger.log.remove(sink)


def _target(inner: FakeInner, **kwargs: Any) -> SlurmTarget:
    return SlurmTarget(
        inner=inner, working_directory=inner.working_directory, **kwargs
    )


@pytest.mark.unit
class TestLinkLost:
    """Which errors mean the login node is out of reach."""

    @pytest.mark.parametrize(
        ("cause", "lost"),
        [
            (OSError(113, "No route to host"), True),
            (ConnectionResetError(), True),
            (ConnectionLost("closed"), True),
            (SFTPNoConnection("no connection"), True),
            (PermissionDenied("bad key"), False),
            (ValueError("bad output"), False),
            (None, False),
        ],
    )
    def test_cause_decides(
        self, cause: BaseException | None, lost: bool
    ) -> None:
        """A dropped link retries; a refused login or a bug does not."""
        error = TaskExecutionError("failed")
        error.__cause__ = cause
        assert _link_lost(error) is lost

    def test_a_bare_local_error_is_not_a_lost_link(self) -> None:
        """A local transport's missing file is not the network."""
        assert not _link_lost(FileNotFoundError("slurm-job.json"))
        assert _link_lost(ConnectionLost("closed"))

    def test_a_lost_machine_is_the_scheduler_s(self) -> None:
        """The scheduler moves a task whose machine is gone."""
        error = TargetLostError("node gone")
        error.__cause__ = OSError()
        assert not _link_lost(error)


@pytest.mark.unit
class TestDroppedLink:
    """A poll that loses the login node keeps the task waiting."""

    async def test_poll_waits_out_a_dropped_link(
        self, tmp_path: Path, warnings: list[str]
    ) -> None:
        """
        The job runs on without the login node, so a poll that cannot reach
        it reports the job as still running, and finds it again after.
        """
        inner = DroppingInner(working_directory=str(tmp_path))
        inner.responds(squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n"))
        target = _target(inner)
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )

        inner.cut()
        assert await target.poll(handle) is None
        assert await target.poll(handle) is None
        warned = [m for m in warnings if "unreachable" in m]
        assert len(warned) == 1
        assert "77" in warned[0]

        inner.cut(False)
        assert await target.poll(handle) is None
        assert target._link_down_since is None
        (tmp_path / "exit_code").write_text("0\n")
        assert await target.poll(handle) == 0

    async def test_poll_fails_once_the_link_stays_down(
        self, tmp_path: Path
    ) -> None:
        """Past reconnect_timeout the task fails, naming the job."""
        inner = DroppingInner(working_directory=str(tmp_path)).cut()
        target = _target(inner, reconnect_timeout=0.0)
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )

        with pytest.raises(TaskExecutionError, match="77 may still be"):
            await target.poll(handle)

    async def test_other_errors_still_fail_the_poll(
        self, tmp_path: Path
    ) -> None:
        """Only a lost link is waited out."""
        target = _target(RefusingInner(working_directory=str(tmp_path)))
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )

        with pytest.raises(TaskExecutionError, match="failed"):
            await target.poll(handle)

    async def test_logs_read_empty_while_the_link_is_down(
        self, tmp_path: Path
    ) -> None:
        """
        The stream reads the logs after every poll: a read that raised there
        would fail the task the poll just kept alive.
        """
        inner = DroppingInner(working_directory=str(tmp_path)).cut()
        handle = JobHandle(pid=None, job_dir=str(tmp_path))

        assert await _target(inner).read_output(handle) == (b"", b"")

    async def test_logs_wait_for_the_next_good_poll(
        self, tmp_path: Path
    ) -> None:
        """Polls alone try the login node while it is down, not log reads."""
        inner = DroppingInner(working_directory=str(tmp_path)).cut()
        inner.responds(squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n"))
        target = _target(inner)
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )
        (tmp_path / "stdout.log").write_text("out\n")

        assert await target.poll(handle) is None
        inner.cut(False)
        assert await target.read_output(handle) == (b"", b"")
        assert await target.poll(handle) is None
        assert (await target.read_output(handle))[0] == b"out\n"

    async def test_a_link_dying_under_a_command_is_waited_out(
        self, tmp_path: Path
    ) -> None:
        """Asyncssh's own error, unwrapped by horus-ssh, counts too."""
        inner = DroppingInner(working_directory=str(tmp_path)).cut(raw=True)
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )

        assert await _target(inner).poll(handle) is None

    async def test_a_cancel_during_the_outage_stops_the_task(
        self, tmp_path: Path, warnings: list[str]
    ) -> None:
        """
        The cancel cannot reach the cluster: the task stops at once instead
        of waiting out the outage, and says the job may live on.
        """
        inner = DroppingInner(working_directory=str(tmp_path)).cut()
        target = _target(inner)
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )

        with pytest.raises(TaskExecutionError):
            await target.send_signal(handle, signal.SIGTERM)

        assert await target.poll(handle) == 1
        assert any("Could not cancel Slurm job 77" in m for m in warnings)

    async def test_a_cancel_that_missed_is_sent_again(
        self, tmp_path: Path
    ) -> None:
        """Back online, the next poll cancels the job it was asked to."""
        inner = DroppingInner(working_directory=str(tmp_path))
        inner.responds(squeue=FakeProcess(stdout=b""))
        target = _target(inner, exit_code_retries=0)
        handle = JobHandle(
            pid=None, job_dir=str(tmp_path), extra={"job_id": "77"}
        )
        inner.cut()
        with pytest.raises(TaskExecutionError):
            await target.send_signal(handle, signal.SIGTERM)

        inner.cut(False)
        assert await target.poll(handle) == 1
        assert inner.commands_starting("scancel 77")


def _lost_run(  # noqa: PLR0913 - one knob per record field under test
    root: Path,
    execution: str,
    *,
    job_id: str = "777",
    fingerprint: str | None = "F",
    exit_code: int | None = None,
    submitted: datetime | None = None,
    partition: str | None = None,
) -> SlurmJobRecord:
    """Leave the record of a job an earlier execution of task-1 submitted."""
    sbatch = SlurmTarget(
        inner=FakeInner(working_directory=str(root)),
        working_directory=str(root),
        partition=partition,
    )._sbatch_summary()
    work = root / ".horus_tasks" / "task-1" / execution
    side = work / "side-artifacts"
    side.mkdir(parents=True)
    (side / STDOUT_FILE).write_text(f"{execution} out\n")
    job_dir = work / ".horus_job" / "aaaa0000"
    job_dir.mkdir(parents=True)
    record = SlurmJobRecord(
        job_id=job_id,
        state="RUNNING",
        states=[
            StateChange(state="SUBMITTED", at=submitted or datetime.now(UTC))
        ],
        script="#!/bin/bash\n",
        script_path=f"{job_dir}/job.sh",
        working_dir=str(work),
        job_dir=str(job_dir),
        stdout_path=str(side / STDOUT_FILE),
        stderr_path=str(side / "slurm-stderr.log"),
        exit_code=exit_code,
        fingerprint=fingerprint,
        sbatch=sbatch,
    )
    (side / RECORD_FILE).write_text(record.model_dump_json())
    return record


def _resumed_task(root: Path) -> _Task:
    """Task-1 in a fresh execution folder next to the earlier ones."""
    work = root / ".horus_tasks" / "task-1" / "new"
    work.mkdir(parents=True)
    return _Task(str(work))


@pytest.mark.unit
class TestReattach:
    """A resumed run watches the job its lost run left behind."""

    async def _launch(self, target: SlurmTarget, task: _Task) -> JobHandle:
        return await target.launch(
            "echo hi",
            cwd=task.working_dir,
            env=None,
            job_dir=f"{task.working_dir}/.horus_job/bbbb1111",
        )

    async def test_watches_a_lost_job_still_in_the_queue(
        self, tmp_path: Path
    ) -> None:
        """No second sbatch: the same job is watched, its logs read."""
        lost = _lost_run(tmp_path, "old")
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n"),
            sbatch=FakeProcess(stdout=b"888\n"),
        )
        target = _target(inner)
        _bind(target, task)

        assert await target.reattach("F", resume=True)
        handle = await self._launch(target, task)

        assert not inner.commands_starting("sbatch")
        assert handle.job_dir == lost.job_dir
        assert (handle.extra or {})["job_id"] == "777"
        assert Path(task.working_dir, JOB_ID_FILE).read_text() == "777"
        assert _read_record(task).job_id == "777"
        old = Path(lost.working_dir, "side-artifacts", RECORD_FILE)
        assert (
            SlurmJobRecord.model_validate_json(old.read_text()).fingerprint
            is None
        )
        out, _err = await target.read_output(handle)
        assert out == b"old out\n"
        assert await target.poll(handle) is None

    async def test_picks_up_a_lost_job_that_exited_0(
        self, tmp_path: Path
    ) -> None:
        """A job that finished while nobody watched still counts."""
        lost = _lost_run(tmp_path, "old")
        Path(lost.job_dir, "exit_code").write_text("0\n")
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"")
        )
        target = _target(inner)
        _bind(target, task)

        assert await target.reattach("F", resume=True)
        handle = await self._launch(target, task)

        assert await target.poll(handle) == 0
        assert _read_record(task).exit_code == 0

    @pytest.mark.parametrize(
        ("fields", "exit_file"),
        [
            ({"fingerprint": "G"}, None),
            ({"fingerprint": None}, None),
            ({"exit_code": 3}, None),
            ({"partition": "gpu"}, None),
            ({}, "1\n"),
        ],
        ids=[
            "changed-task",
            "old-record",
            "seen-ending",
            "changed-resources",
            "failed-alone",
        ],
    )
    async def test_submits_again_otherwise(
        self, tmp_path: Path, fields: dict[str, Any], exit_file: str | None
    ) -> None:
        """
        A changed task, a job Horus saw end, or one that failed on its own
        runs again from scratch.
        """
        lost = _lost_run(tmp_path, "old", **fields)
        if exit_file is not None:
            Path(lost.job_dir, "exit_code").write_text(exit_file)
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b""),
            sbatch=FakeProcess(stdout=b"888\n"),
        )
        target = _target(inner)
        _bind(target, task)

        assert not await target.reattach("F", resume=True)
        handle = await self._launch(target, task)

        assert (handle.extra or {})["job_id"] == "888"
        assert _read_record(task).fingerprint == "F"

    async def test_a_fresh_run_only_records_the_fingerprint(
        self, tmp_path: Path
    ) -> None:
        """Without a resume nothing is looked up: the folder is new."""
        _lost_run(tmp_path, "old")
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n"),
            sbatch=FakeProcess(stdout=b"888\n"),
        )
        target = _target(inner)
        _bind(target, task)

        assert not await target.reattach("F", resume=False)
        await self._launch(target, task)

        assert not inner.commands_starting("squeue")
        assert _read_record(task).fingerprint == "F"

    async def test_the_newest_lost_job_wins(self, tmp_path: Path) -> None:
        """An older execution's job is the earlier attempt."""
        now = datetime.now(UTC)
        _lost_run(tmp_path, "a", job_id="1", submitted=now - timedelta(1))
        _lost_run(tmp_path, "b", job_id="2", submitted=now)
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n")
        )
        target = _target(inner)
        _bind(target, task)

        assert await target.reattach("F", resume=True)
        handle = await self._launch(target, task)

        assert (handle.extra or {})["job_id"] == "2"

    async def test_a_copy_does_not_watch_it_too(self, tmp_path: Path) -> None:
        """Only the target the task runs on takes the lost job."""
        _lost_run(tmp_path, "old")
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n"),
            sbatch=FakeProcess(stdout=b"888\n"),
        )
        target = _target(inner)
        _bind(target, task)
        assert await target.reattach("F", resume=True)

        copy = target.idle_copy()
        _bind(copy, task)
        handle = await self._launch(copy, task)

        assert (handle.extra or {})["job_id"] == "888"

    async def test_a_new_task_on_the_target_forgets_it(
        self, tmp_path: Path
    ) -> None:
        """A pooled target that never launched it must not hand it on."""
        _lost_run(tmp_path, "old")
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n"),
            sbatch=FakeProcess(stdout=b"888\n"),
        )
        target = _target(inner)
        _bind(target, task)
        assert await target.reattach("F", resume=True)

        _bind(target, task)
        handle = await self._launch(target, task)

        assert (handle.extra or {})["job_id"] == "888"

    @pytest.mark.parametrize("raw", [False, True])
    async def test_an_unreachable_cluster_is_not_no_job(
        self, tmp_path: Path, raw: bool
    ) -> None:
        """
        A lookup the link drops under raises, as the error hosts stop on,
        rather than say "none".
        """
        _lost_run(tmp_path, "old")
        task = _resumed_task(tmp_path)
        inner = DroppingInner(working_directory=str(tmp_path)).cut(raw=raw)
        target = _target(inner)
        _bind(target, task)

        with pytest.raises(TaskExecutionError):
            await target.reattach("F", resume=True)

    async def test_an_execution_without_a_record_is_skipped(
        self, tmp_path: Path
    ) -> None:
        """One that failed before submitting leaves no record to read."""
        _lost_run(tmp_path, "old")
        (tmp_path / ".horus_tasks" / "task-1" / "early").mkdir()
        task = _resumed_task(tmp_path)
        inner = FakeInner(working_directory=str(tmp_path)).responds(
            squeue=FakeProcess(stdout=b"RUNNING|node1|cpu\n")
        )
        target = _target(inner)
        _bind(target, task)

        assert await target.reattach("F", resume=True)
