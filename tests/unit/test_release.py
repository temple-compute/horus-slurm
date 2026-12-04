#
# horus-slurm
# Copyright (c) 2026 Temple Compute
#
# MIT License
#
"""
Calendar versioned releases: the next tag scripts/release.sh picks, and the
tag check the Release workflow runs first.
"""

import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
RELEASE_SH = ROOT / "scripts" / "release.sh"
WORKFLOW = ROOT / ".github" / "workflows" / "release.yaml"
# How GitHub Actions runs a bash `run:` step.
BASH_FLAGS = ("--noprofile", "--norc", "-eo", "pipefail", "-c")


def _today() -> str:
    """Today's UTC date as the tag writes it."""
    now = datetime.now(UTC)
    return f"{now.year}.{now.month}.{now.day}"


def _git(cwd: Path, *args: str) -> str:
    """Run git without the user's config (no signing, no hooks)."""
    env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
    }
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    ).stdout


@pytest.fixture
def clone(tmp_path: Path) -> Path:
    """A clone whose origin has one commit on main."""
    origin = tmp_path / "origin.git"
    work = tmp_path / "work"
    _git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    _git(tmp_path, "clone", "-q", str(origin), str(work))
    _git(work, "commit", "-q", "--allow-empty", "-m", "init")
    _git(work, "push", "-q", "origin", "HEAD:main")
    return work


def _dry_run(clone: Path) -> str:
    """The tag ``release.sh --dry-run`` prints."""
    before = _today()
    tag = subprocess.run(
        [str(RELEASE_SH), "--dry-run"],
        cwd=clone,
        env={**os.environ, "GIT_CONFIG_GLOBAL": os.devnull},
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    # Midnight UTC may pass between the two reads.
    assert tag.split(".")[:3] in (
        f"v{before}".split("."),
        f"v{_today()}".split("."),
    )
    return tag


def _push_tags(clone: Path, *tags: str) -> None:
    """Tag HEAD with ``tags`` on origin only, so the script must fetch them."""
    for tag in tags:
        _git(clone, "tag", tag)
    _git(clone, "push", "-q", "origin", "--tags")
    _git(clone, "tag", "-d", *tags)


def test_first_release_of_the_day_is_the_bare_date(clone: Path) -> None:
    """No tag for today gives the bare date; old tags don't count."""
    _push_tags(clone, "v0.7.1", "v2020.1.1", "v2020.1.1.4")
    assert _dry_run(clone) == f"v{_today()}"


def test_second_release_of_the_day_is_one(clone: Path) -> None:
    """After the bare date tag, the counter starts at 1."""
    _push_tags(clone, f"v{_today()}")
    assert _dry_run(clone) == f"v{_today()}.1"


def test_next_release_counts_up(clone: Path) -> None:
    """N is one past today's highest N on origin, compared as a number."""
    today = _today()
    _push_tags(clone, f"v{today}", *(f"v{today}.{n}" for n in range(1, 11)))
    assert _dry_run(clone) == f"v{today}.11"


def _check_tag(tag: str) -> int:
    """Exit code of the Release workflow's first step for ``tag``."""
    step = yaml.safe_load(WORKFLOW.read_text())["jobs"]["release"]["steps"][0]
    assert step["env"]["TAG"] == "${{ github.event.release.tag_name }}"
    return subprocess.run(
        ["bash", *BASH_FLAGS, step["run"]],
        env={**os.environ, "TAG": tag},
        check=False,
        capture_output=True,
    ).returncode


@pytest.mark.parametrize(
    "tag", ["v2026.12.4", "v2026.12.4.1", "v2028.2.29", "v2028.2.29.12"]
)
def test_workflow_accepts_calendar_tags(tag: str) -> None:
    """A real date, no zero padding, with or without N."""
    assert _check_tag(tag) == 0


@pytest.mark.parametrize(
    "tag",
    [
        "v0.7.1",
        "v2026.12",
        "v2026.12.4.",
        "v2026.12.4.1.2",
        "2026.12.4.1",
        "v2026.2.30.1",
        "v2027.2.29.1",
        "v2026.13.1.1",
        "v2026.02.4.1",
        "v2026.12.4.1; true",
        "v2026.12.4.1\n",
    ],
)
def test_workflow_rejects_other_tags(tag: str) -> None:
    """Semver, impossible dates, zero padding and junk fail."""
    assert _check_tag(tag) != 0
