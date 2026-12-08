# This file is part of ctrl_bps_htcondor.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This software is dual licensed under the GNU General Public License and also
# under a 3-clause BSD license. Recipients may choose which of these licenses
# to use; please see the files gpl-3.0.txt and/or bsd_license.txt,
# respectively. If you choose the GPL option then the following text applies
# (but note that there is still no warranty even if you opt for BSD instead):
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.

"""Tests of the live-test helpers and hooks that don't need an HTCondor pool.

The live tests use these helpers only when something goes wrong (or at the
end of the session, where coverage doesn't measure), so they're tested here.
"""

import os
import re
import shutil
import subprocess
import types
from pathlib import Path

import pytest

from lsst.ctrl.bps.htcondor.constants import HTC_JOB_OUT_OF_RESOURCES, HTC_MEMORY_HOLD_SUBCODES

from . import conftest, htc_live_utils
from .htc_live_utils import (
    _PROBE_SCRIPT,
    _SESSION_NAME_RE,
    DEFAULT_KEEP_SESSIONS,
    JOB_ENV_PREFIX,
    JOB_SCRIPT,
    LIVE_ENV_VAR,
    LIVE_KEEP_ENV_VAR,
    LIVE_SESSION_KEY,
    LIVE_TMPDIR_ENV_VAR,
    NO_PYTHON_EXIT_CODE,
    MemoryProbe,
    cancel_on_error,
    fill_job_script,
    live_base_dir,
    live_keep_sessions,
    prune_live_sessions,
    read_events,
    schedd_version,
    write_job_script,
)

_CONFIG = {"CGROUP_MEMORY_LIMIT_POLICY": "hard"}

# A live-runs directory that is certainly not under /tmp (never created).
_NOT_TMP = Path("/nonexistent/bpslive_runs")


@pytest.mark.parametrize(
    ("enforced", "started", "expected", "unexpected"),
    [
        (True, True, None, ("never started", "didn't hold")),
        (False, True, "didn't hold a job", ("never started",)),
        (False, False, "never started", ("didn't hold",)),
    ],
)
def test_memory_probe_describe(enforced, started, expected, unexpected):
    """`MemoryProbe.describe` says what to check for each outcome.

    Parameters
    ----------
    enforced : `bool`
        Whether the probe job was held for its memory.
    started : `bool`
        Whether the probe job started.
    expected : `str` or `None`
        Text the description must contain, if any.
    unexpected : `tuple` [`str`]
        Text the description must not contain.
    """
    hold = (HTC_JOB_OUT_OF_RESOURCES, HTC_MEMORY_HOLD_SUBCODES[-1]) if enforced else (None, None)
    probe = MemoryProbe(enforced, started, *hold, "memory exceeded" if enforced else "", "outcome", _CONFIG)
    text = probe.describe()
    assert text.startswith("Memory probe: outcome")
    assert "CGROUP_MEMORY_LIMIT_POLICY = hard" in text
    assert (f"hold {hold[0]}/{hold[1]}: memory exceeded" in text) == enforced
    if expected:
        assert expected in text
    for phrase in unexpected:
        assert phrase not in text


@pytest.mark.parametrize(
    ("ad", "expected"),
    [
        ({"CondorVersion": "$CondorVersion: 25.0.14 2026-08-30 $"}, "$CondorVersion: 25.0.14 2026-08-30 $"),
        ({}, "unknown"),
    ],
)
def test_schedd_version(ad, expected):
    """The version comes from the schedd ad's ``CondorVersion``.

    Parameters
    ----------
    ad : `dict` [`str`, `str`]
        Stand-in for the schedd ad.
    expected : `str`
        Version string to return.
    """
    assert schedd_version(ad) == expected


class _FakeService:
    """Stands in for `HTCondorService`: records the runs it cancels."""

    def __init__(self):
        self.cancelled = []

    def cancel(self, run_id):
        self.cancelled.append(run_id)
        return True, ""


def test_cancel_on_error():
    """The run's DAG is removed if the block fails, and only then."""
    service = _FakeService()
    submitted = types.SimpleNamespace(run_id="1234.0", name="bpslive_test")

    with cancel_on_error(service, submitted):
        pass
    assert service.cancelled == []

    with pytest.raises(AssertionError), cancel_on_error(service, submitted):
        raise AssertionError("a failed check")
    assert service.cancelled == ["1234.0"]


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        (
            JOB_SCRIPT,
            [f"alloc_status={NO_PYTHON_EXIT_CODE}\n", f"env | grep '^{JOB_ENV_PREFIX}'"],
        ),
        (_PROBE_SCRIPT, [f"pick_python || exit {NO_PYTHON_EXIT_CODE}\n"]),
    ],
    ids=["job", "probe"],
)
def test_fill_job_script(template, expected):
    """Every placeholder is filled in, and the result is valid bash.

    Parameters
    ----------
    template : `str`
        Job script template.
    expected : `list` [`str`]
        Text the filled script must contain, for the placeholders whose
        values no other unit test checks.
    """
    script = fill_job_script(template)

    assert not re.search(r"@[A-Z_]+@", script)
    for text in expected:
        assert text in script
    # -n: bash only parses the script; nothing runs.
    result = subprocess.run(
        [shutil.which("bash"), "-n"], input=script, capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("submit", "on_path", "expected"),
    [
        ("exec", True, "submit"),
        ("exec", False, "submit"),
        (None, True, "path"),
        ("noexec", True, "path"),
        (None, False, None),
    ],
)
def test_pick_python(tmp_path, submit, on_path, expected):
    """The job scripts pick the submit side's python, else python3 on the
    PATH.

    Parameters
    ----------
    tmp_path : `pathlib.Path`
        Pytest fixture (nothing is submitted, so /tmp is fine).
    submit : `str` or `None`
        Whether the submit side's python exists, and whether it's
        executable.
    on_path : `bool`
        Whether a python3 is on the PATH.
    expected : `str` or `None`
        Which python is picked, or `None` if none is.
    """
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    paths = {"submit": tmp_path / "submit python", "path": bin_dir / "python3"}
    if submit is not None:
        paths["submit"].write_text("#!/bin/sh\n")
        paths["submit"].chmod(0o755 if submit == "exec" else 0o644)
    if on_path:
        paths["path"].write_text("#!/bin/sh\n")
        paths["path"].chmod(0o755)
    script = fill_job_script(
        '@PICK_PYTHON@\npick_python || exit @NO_PYTHON_EXIT_CODE@\necho "$python"\n',
        submit_python=str(paths["submit"]),
    )

    # Only bin_dir on the PATH, so this machine's own python3 isn't found.
    result = subprocess.run(
        [shutil.which("bash"), "-c", script],
        env={"PATH": str(bin_dir)},
        capture_output=True,
        text=True,
        check=False,
    )

    if expected is None:
        assert result.returncode == NO_PYTHON_EXIT_CODE
        assert "No python on" in result.stderr
    else:
        assert (result.returncode, result.stdout) == (0, f"{paths[expected]}\n")


@pytest.mark.parametrize("gnu_date", [True, False], ids=["gnu_date", "no_percent_n"])
def test_job_script_times(tmp_path, gnu_date):
    """The job script records times the events reader can parse, also where
    date has no %N (macOS's prints a literal N).

    Parameters
    ----------
    tmp_path : `pathlib.Path`
        Pytest fixture (nothing is submitted, so /tmp is fine).
    gnu_date : `bool`
        Whether to use this machine's date (else one that prints a literal
        N for %N, like macOS's).
    """
    script = write_job_script(tmp_path)
    events_dir = tmp_path / "events"
    events_dir.mkdir()
    env = dict(os.environ)
    if not gnu_date:
        fake_date = tmp_path / "bin" / "date"
        fake_date.parent.mkdir()
        fake_date.write_text("#!/bin/sh\necho 1734200000.N\n")
        fake_date.chmod(0o755)
        env["PATH"] = f"{fake_date.parent}{os.pathsep}{env['PATH']}"

    result = subprocess.run(
        [shutil.which("bash"), str(script), str(events_dir), "job", "0", "0", "0"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    job = read_events(events_dir)["job"]
    assert len(job.starts) == len(job.ends) == 1, job
    if not gnu_date:
        assert job.starts == job.ends == [1734200000.0], job


def test_live_base_dir(monkeypatch):
    """The base directory comes from the env var, and /tmp is refused.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    """
    # Not DEFAULT_LIVE_DIR itself: the package may be built under /tmp.
    monkeypatch.setattr(htc_live_utils, "DEFAULT_LIVE_DIR", _NOT_TMP / "default")
    monkeypatch.delenv(LIVE_TMPDIR_ENV_VAR, raising=False)
    assert live_base_dir() == _NOT_TMP / "default"
    monkeypatch.setenv(LIVE_TMPDIR_ENV_VAR, str(_NOT_TMP / "other"))
    assert live_base_dir() == _NOT_TMP / "other"
    for under_tmp in ("/tmp", "/tmp/live_runs"):
        monkeypatch.setenv(LIVE_TMPDIR_ENV_VAR, under_tmp)
        with pytest.raises(ValueError, match="can't run under /tmp"):
            live_base_dir()


@pytest.mark.parametrize(("value", "expected"), [("", DEFAULT_KEEP_SESSIONS), (" 5 ", 5), ("0", 0)])
def test_live_keep_sessions(monkeypatch, value, expected):
    """The number of kept sessions comes from the env var.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    value : `str`
        Value of the env var.
    expected : `int`
        Number of sessions to keep.
    """
    monkeypatch.setenv(LIVE_KEEP_ENV_VAR, value)
    assert live_keep_sessions() == expected


@pytest.mark.parametrize("value", ["-1", "two", "1.5"])
def test_live_keep_sessions_bad(monkeypatch, value):
    """A value that isn't a non-negative integer is refused.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    value : `str`
        Value of the env var.
    """
    monkeypatch.setenv(LIVE_KEEP_ENV_VAR, value)
    with pytest.raises(ValueError, match=LIVE_KEEP_ENV_VAR):
        live_keep_sessions()


@pytest.mark.parametrize(
    ("keep", "current", "removed"),
    [
        # current is the newest: it and the 2 newest others are kept.
        (3, 4, [0, 1]),
        # current isn't the newest (clock change): kept, plus 2 newest others.
        (3, 1, [0, 2]),
        (1, 4, [0, 1, 2, 3]),
        (10, 4, []),
        (0, 4, []),
    ],
)
def test_prune_live_sessions(tmp_path, keep, current, removed):
    """Only the newest sessions and the current one are kept.

    Parameters
    ----------
    tmp_path : `pathlib.Path`
        Pytest fixture (nothing is submitted, so /tmp is fine).
    keep : `int`
        Number of sessions to keep.
    current : `int`
        Index of the current session.
    removed : `list` [`int`]
        Indices of the sessions that should be removed.
    """
    names = [f"session_2026120{day}T120000_abcdef" for day in range(1, 6)]
    for name in names:
        (tmp_path / name).mkdir()
    # Not sessions: never removed.
    (tmp_path / "notes").mkdir()
    (tmp_path / "session_file").write_text("")

    result = prune_live_sessions(tmp_path, keep, names[current])

    assert sorted(path.name for path in result) == [names[i] for i in removed]
    left = {path.name for path in tmp_path.iterdir()}
    assert left == {"notes", "session_file"} | {n for i, n in enumerate(names) if i not in removed}


def test_prune_live_sessions_no_base(tmp_path):
    """A base directory that doesn't exist yet is not an error.

    Parameters
    ----------
    tmp_path : `pathlib.Path`
        Pytest fixture.
    """
    assert prune_live_sessions(tmp_path / "missing", 3, "session_20261201T120000_abcdef") == []


def _fake_config(**attrs):
    """Return a stand-in for `pytest.Config` with its own stash.

    Parameters
    ----------
    **attrs
        Other attributes, e.g. ``getoption``.

    Returns
    -------
    config : `types.SimpleNamespace`
        Object with a ``stash`` and the given attributes.
    """
    return types.SimpleNamespace(stash=pytest.Stash(), **attrs)


def test_configure_not_live(monkeypatch):
    """Without the live tests, no session is set up.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    """
    monkeypatch.delenv(LIVE_ENV_VAR, raising=False)
    config = _fake_config()
    conftest.pytest_configure(config)
    assert LIVE_SESSION_KEY not in config.stash


def test_configure_controller(monkeypatch):
    """The controller (or a run without xdist) picks a new session name.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    """
    monkeypatch.setenv(LIVE_ENV_VAR, "1")
    monkeypatch.setenv(LIVE_TMPDIR_ENV_VAR, str(_NOT_TMP))
    monkeypatch.delenv(LIVE_KEEP_ENV_VAR, raising=False)
    config = _fake_config()
    conftest.pytest_configure(config)
    assert _SESSION_NAME_RE.fullmatch(config.stash[LIVE_SESSION_KEY])


def test_configure_worker_and_node(monkeypatch):
    """An xdist worker uses the session name its controller passed it.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    """
    monkeypatch.setenv(LIVE_ENV_VAR, "1")
    controller = _fake_config()
    controller.stash[LIVE_SESSION_KEY] = "session_20261201T120000_abcdef"
    node = types.SimpleNamespace(config=controller, workerinput={})
    conftest.pytest_configure_node(node)

    worker = _fake_config(workerinput=node.workerinput)
    conftest.pytest_configure(worker)
    assert worker.stash[LIVE_SESSION_KEY] == "session_20261201T120000_abcdef"


def test_configure_node_not_live():
    """Without a live session, nothing is passed to the workers."""
    node = types.SimpleNamespace(config=_fake_config(), workerinput={})
    conftest.pytest_configure_node(node)
    assert node.workerinput == {}


@pytest.mark.parametrize(
    ("env_var", "value"), [(LIVE_TMPDIR_ENV_VAR, "/tmp/live_runs"), (LIVE_KEEP_ENV_VAR, "-1")]
)
def test_configure_bad_settings(monkeypatch, env_var, value):
    """Bad settings stop the session with a usage error, not a traceback.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    env_var : `str`
        The setting.
    value : `str`
        Its bad value.
    """
    monkeypatch.setenv(LIVE_ENV_VAR, "1")
    monkeypatch.setenv(LIVE_TMPDIR_ENV_VAR, str(_NOT_TMP))  # the package may be under /tmp
    monkeypatch.setenv(env_var, value)
    with pytest.raises(pytest.UsageError, match=env_var):
        conftest.pytest_configure(_fake_config())


@pytest.mark.parametrize(("live", "dist"), [("", "load"), ("1", "loadfile"), ("1", "no")])
def test_make_scheduler_default(monkeypatch, live, dist):
    """The default xdist scheduler is kept unless live tests use ``load``.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    live : `str`
        Value of the live-tests env var.
    dist : `str`
        The ``--dist`` option.
    """
    monkeypatch.setenv(LIVE_ENV_VAR, live)
    config = _fake_config(getoption={"dist": dist}.__getitem__)
    assert conftest.pytest_xdist_make_scheduler(config, None) is None


def test_make_scheduler_work_stealing(monkeypatch):
    """Live tests under ``--dist load`` get the work-stealing scheduler.

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Pytest fixture.
    """
    scheduler = pytest.importorskip("xdist.scheduler")

    def fake_work_stealing(config, log):
        return ("stealing", config, log)

    monkeypatch.setattr(scheduler, "WorkStealingScheduling", fake_work_stealing)
    monkeypatch.setenv(LIVE_ENV_VAR, "1")
    config = _fake_config(getoption={"dist": "load"}.__getitem__)
    assert conftest.pytest_xdist_make_scheduler(config, "log") == ("stealing", config, "log")
