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

"""Tests of the live-test helpers that don't need an HTCondor pool.

The live tests use these helpers only when something goes wrong (or at the
end of the session, where coverage doesn't measure), so they're tested here.
"""

import os
import re
import shutil
import subprocess

import pytest

from lsst.ctrl.bps.htcondor.constants import HTC_JOB_OUT_OF_RESOURCES, HTC_MEMORY_HOLD_SUBCODES

from .htc_live_utils import (
    _PROBE_SCRIPT,
    JOB_SCRIPT,
    NO_PYTHON_EXIT_CODE,
    MemoryProbe,
    fill_job_script,
    read_events,
    schedd_version,
    write_job_script,
)

_CONFIG = {"CGROUP_MEMORY_LIMIT_POLICY": "hard"}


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


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        (JOB_SCRIPT, [f"alloc_status={NO_PYTHON_EXIT_CODE}\n"]),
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
