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

"""Helpers for tests that submit real workflows to a live HTCondor pool.

These helpers build small GenericWorkflows whose jobs run a tiny shell
script (no pipetask, no butler), submit them through `HTCondorService`,
wait for the DAG to leave the queue, and read back what the jobs recorded.

Every job writes ``<events_dir>/<job name>.events`` with one line per event::

    start <attempt> <epoch seconds> <hostname> <slot memory MB or ->
    end <attempt> <epoch seconds> <exit code>

so tests can check ordering and retry counts from what actually ran instead
of from what HTCondor or the plugin says happened. Each attempt also writes
``attempt <n>`` to its stdout, and the job's environment variables whose
names start with `JOB_ENV_PREFIX` to ``<events_dir>/<job name>.env``.
"""

from __future__ import annotations

__all__ = [
    "DEFAULT_KEEP_SESSIONS",
    "DEFAULT_LIVE_DIR",
    "EXACT_SLOT_REQUIREMENTS",
    "JOB_ENV_PREFIX",
    "LIVE_ENV_VAR",
    "LIVE_KEEP_ENV_VAR",
    "LIVE_PROJECT",
    "LIVE_RUN_PREFIX",
    "LIVE_SESSION_KEY",
    "LIVE_TMPDIR_ENV_VAR",
    "NO_PYTHON_EXIT_CODE",
    "PICK_PYTHON",
    "JobEvents",
    "LiveRun",
    "MemoryProbe",
    "SubmittedRun",
    "cancel_on_error",
    "describe_versions",
    "execute_node_systems",
    "fill_job_script",
    "live_base_dir",
    "live_keep_sessions",
    "live_tests_enabled",
    "make_job",
    "make_live_config",
    "make_run_name",
    "make_session_name",
    "make_workflow",
    "ping_schedd",
    "probe_memory_enforcement",
    "prune_live_sessions",
    "read_events",
    "read_job_env",
    "restart_and_wait",
    "schedd_version",
    "submit_and_wait",
    "submit_workflow",
    "wait_for_run",
    "wait_for_start",
    "write_job_script",
]

import contextlib
import dataclasses
import getpass
import importlib.metadata
import logging
import os
import re
import shlex
import shutil
import stat
import sys
import time
import uuid
from collections.abc import Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

import classad2
import htcondor2
import pytest
from htcondor2 import Collector, DaemonTypes, JobEventLog, JobEventType, Schedd, Submit

from lsst.ctrl.bps import (
    BpsConfig,
    GenericWorkflow,
    GenericWorkflowExec,
    GenericWorkflowJob,
    WmsRunReport,
    WmsStates,
)
from lsst.ctrl.bps.htcondor import HTCondorService
from lsst.ctrl.bps.htcondor.constants import HTC_JOB_OUT_OF_RESOURCES
from lsst.ctrl.bps.htcondor.htcondor_compat import compat_submit_ad
from lsst.ctrl.bps.htcondor.htcondor_config import HTC_DEFAULTS_URI
from lsst.daf.butler import Config

_LOG = logging.getLogger(__name__)

LIVE_ENV_VAR = "CTRL_BPS_HTCONDOR_LIVE_TESTS"
"""Set to a non-empty value to run the live tests."""

LIVE_TMPDIR_ENV_VAR = "CTRL_BPS_HTCONDOR_LIVE_TMPDIR"
"""Optional base directory for the runs (instead of `DEFAULT_LIVE_DIR`);
must be visible to the execute nodes and not under /tmp (DAGMan refuses it).
"""

# Not inside tests/.tests (scons's output directory) on purpose: after every
# scons test run, sconsUtils searches all of tests/.tests for *.failed files.
# Kept live runs would make that search slower on shared file systems, even
# for scons runs without the live tests, and a run file named *.failed would
# make scons report a failure. ``scons --clean`` removes this directory
# (tests/SConscript).
DEFAULT_LIVE_DIR = Path(__file__).parent / ".live_runs"
"""Default base directory for the runs."""

LIVE_KEEP_ENV_VAR = "CTRL_BPS_HTCONDOR_LIVE_KEEP_SESSIONS"
"""Number of pytest sessions whose runs are kept (0 keeps all)."""

DEFAULT_KEEP_SESSIONS = 3
"""Sessions kept by default, as pytest does for ``tmp_path``.

Unlike the usual LSST test directories, which are always removed, runs are
kept, passed or failed: a live test's failure usually depends on the state of
the pool and may not happen again on a rerun, and a passed run is useful to
compare with a failed one.
"""

LIVE_SESSION_KEY = pytest.StashKey[str]()
"""Key in the pytest config's stash for this session's directory name."""

_SESSION_NAME_RE = re.compile(r"session_\d{8}T\d{6}_[0-9a-f]{6}")

LIVE_PROJECT = "ctrl_bps_htcondor_live"
"""``bps_project`` of every job the live tests submit, to find or remove them
(``condor_rm -constraint 'bps_project == "ctrl_bps_htcondor_live"'``).
"""

LIVE_RUN_PREFIX = "bpslive_"
"""Start of every live-test run name, which condor_q shows as the batch name.
condor_q cuts batch names from the end to fit the terminal (about 21
characters at 80 columns), so keep it short.
"""

JOB_ENV_PREFIX = "BPSLIVE_"
"""Start of the names of environment variables the job script records."""

NO_PYTHON_EXIT_CODE = 127
"""Exit code of a job that needs python and finds none.

The same as bash's "command not found".
"""

PICK_PYTHON = """\
# Pick a python on the execute node, where the jobs run without the test's
# environment: the one running the tests (there if the execute nodes mount
# it, e.g., a personal pool on the submit host), else python3 on the PATH.
pick_python() {
    if [[ -x @SUBMIT_PYTHON@ ]]; then
        python=@SUBMIT_PYTHON@
    elif ! python=$(command -v python3); then
        echo "No python on $HOSTNAME: no @SUBMIT_PYTHON@ and no python3 on the PATH" >&2
        return 1
    fi
}
"""
"""Bash function ``pick_python`` that the job scripts share (see
`fill_job_script`). Sets ``python`` or returns 1.
"""

JOB_SCRIPT = """\
#!/bin/bash
# Usage: live_job.sh <events_dir> <job_name> <sleep_seconds> <exit_code> <fail_attempts> \
#                    [<fail_code>] [<alloc_mb>]
# Exits <fail_code> (default 1) on the first <fail_attempts> attempts, then
# exits <exit_code>.  <fail_code> "kill" makes those attempts SIGKILL
# themselves instead. Every attempt first allocates <alloc_mb> MB (default
# 0) in a child process; if that child dies, the attempt exits with its code
# (@NO_PYTHON_EXIT_CODE@ if there's no python to run it).
# Attempts are counted across retries, holds and restarts.
events_dir=$1
name=$2
sleep_secs=${3:-0}
exit_code=${4:-0}
fail_attempts=${5:-0}
fail_code=${6:-1}
alloc_mb=${7:-0}

# Uses more memory than requested: fills <alloc_mb> MB (every page touched).
# Under a cgroup memory limit (memory.max, no swap) the kernel kills it while
# it fills, and HTCondor holds the job (memory_enforcement checks the pool).
USE_TOO_MUCH_MEMORY_PY='import sys; data = b"x" * (int(sys.argv[1]) * 2**20)'

@PICK_PYTHON@

# Seconds since the epoch: to the nanosecond with GNU date, whole seconds
# where date has no %N (macOS's prints a literal N).
now() {
    local stamp
    stamp=$(date +%s.%N)
    echo "${stamp%.N}"
}

counter="${events_dir}/${name}.attempts"
attempt=$(( $(cat "$counter" 2>/dev/null || echo 0) + 1 ))
echo "$attempt" > "$counter"
echo "attempt $attempt"
env | grep '^@ENV_PREFIX@' | sort > "${events_dir}/${name}.env"

# Memory of the slot the job got (shows request_memory scaling).
memory=-
if [[ -n "$_CONDOR_MACHINE_AD" && -f "$_CONDOR_MACHINE_AD" ]]; then
    memory=$(awk '$1 == "Memory" {print $3}' "$_CONDOR_MACHINE_AD")
fi
echo "start $attempt $(now) $(hostname) ${memory:--}" >> "${events_dir}/${name}.events"
if (( alloc_mb > 0 )); then
    if pick_python; then
        "$python" -c "$USE_TOO_MUCH_MEMORY_PY" "$alloc_mb"
        alloc_status=$?
    else
        alloc_status=@NO_PYTHON_EXIT_CODE@
    fi
    if (( alloc_status != 0 )); then
        echo "end $attempt $(now) $alloc_status" >> "${events_dir}/${name}.events"
        exit "$alloc_status"
    fi
fi
sleep "$sleep_secs"
if (( attempt <= fail_attempts )); then
    if [[ "$fail_code" == kill ]]; then
        echo "end $attempt $(now) 137" >> "${events_dir}/${name}.events"
        kill -9 $$
    fi
    exit_code=$fail_code
fi
echo "end $attempt $(now) $exit_code" >> "${events_dir}/${name}.events"
exit "$exit_code"
"""


def live_tests_enabled() -> bool:
    """Return whether live tests were requested via `LIVE_ENV_VAR`.

    Returns
    -------
    enabled : `bool`
        Whether `LIVE_ENV_VAR` is set and not empty.
    """
    return bool(os.environ.get(LIVE_ENV_VAR))


def ping_schedd() -> classad2.ClassAd:
    """Locate the local schedd and run a trivial query against it.

    Returns
    -------
    schedd_ad : `classad2.ClassAd`
        The schedd's ad from the collector (see `schedd_version`).

    Raises
    ------
    htcondor2.HTCondorException
        If the schedd can't be located or queried.
    """
    schedd_ad = Collector().locate(DaemonTypes.Schedd)
    Schedd(schedd_ad).query(constraint="false", projection=["ClusterId"])
    return schedd_ad


def schedd_version(schedd_ad: Mapping[str, Any]) -> str:
    """Return the HTCondor version of a schedd.

    Parameters
    ----------
    schedd_ad : `~collections.abc.Mapping` [`str`, `~typing.Any`]
        The schedd's ad, e.g. from `ping_schedd`.

    Returns
    -------
    version : `str`
        The ad's ``CondorVersion`` string, or ``"unknown"`` if it has none.
    """
    return schedd_ad.get("CondorVersion", "unknown")


def describe_versions() -> str:
    """Return a one-line description of the client and service versions.

    Returns
    -------
    description : `str`
        Versions of the htcondor Python bindings and of the schedd.
    """
    try:
        service = schedd_version(ping_schedd())
    except Exception as exc:  # pragma: no cover - only used for reporting
        service = f"unreachable ({exc})"
    return f"htcondor python bindings {importlib.metadata.version('htcondor')}; schedd {service}"


def execute_node_systems() -> set[str]:
    """Return the operating systems of the pool's execute nodes.

    Returns
    -------
    systems : `set` [`str`]
        ``OpSys`` of every slot the collector knows (e.g., ``LINUX``).
    """
    ads = Collector().query(htcondor2.AdTypes.Startd, projection=["OpSys"])
    return {str(ad.get("OpSys")) for ad in ads}


def fill_job_script(template: str, *, submit_python: str = "") -> str:
    """Return a job script with its placeholders filled in.

    Parameters
    ----------
    template : `str`
        Script with ``@PICK_PYTHON@`` and the other placeholders.
    submit_python : `str`, optional
        Python to try first on the execute node; defaults to the one running
        the tests.

    Returns
    -------
    script : `str`
        The script to write.
    """
    values = {
        "@PICK_PYTHON@": PICK_PYTHON.rstrip("\n"),
        "@SUBMIT_PYTHON@": shlex.quote(submit_python or sys.executable),
        "@NO_PYTHON_EXIT_CODE@": str(NO_PYTHON_EXIT_CODE),
        "@ENV_PREFIX@": JOB_ENV_PREFIX,
    }
    for placeholder, value in values.items():  # PICK_PYTHON first: it has placeholders too
        template = template.replace(placeholder, value)
    return template


def write_job_script(directory: Path) -> Path:
    """Write the job script into a directory.

    Parameters
    ----------
    directory : `pathlib.Path`
        Directory to write ``live_job.sh`` into.

    Returns
    -------
    script : `pathlib.Path`
        Path of the script.
    """
    script = directory / "live_job.sh"
    script.write_text(fill_job_script(JOB_SCRIPT))
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return script


def make_job(
    name: str,
    label: str,
    script: Path,
    events_dir: Path,
    *,
    sleep: float = 0,
    exit_code: int = 0,
    fail_attempts: int = 0,
    fail_code: int | str = 1,
    alloc_mb: int = 0,
    **kwargs,
) -> GenericWorkflowJob:
    """Make a GenericWorkflowJob that runs the live job script.

    Parameters
    ----------
    name : `str`
        Unique job name.
    label : `str`
        Job label.
    script : `pathlib.Path`
        Path to the script made by `write_job_script`.
    events_dir : `pathlib.Path`
        Directory where the job records its events.
    sleep : `float`, optional
        Seconds the job sleeps between its start and end events.
    exit_code : `int`, optional
        Exit code of the final attempt.
    fail_attempts : `int`, optional
        Number of initial attempts that exit ``fail_code``.
    fail_code : `int` or `str`, optional
        Exit code of the failing attempts (e.g., 137 to look like a wrapper
        whose child ran out of memory), or ``"kill"`` to make them SIGKILL
        themselves.
    alloc_mb : `int`, optional
        Memory (MB) every attempt allocates and touches before sleeping.
    **kwargs
        Other GenericWorkflowJob attributes (e.g., ``number_of_retries``).

    Returns
    -------
    job : `lsst.ctrl.bps.GenericWorkflowJob`
        The job.
    """
    gwexec = GenericWorkflowExec("live_job", str(script), False)
    return GenericWorkflowJob(
        name,
        label=label,
        executable=gwexec,
        arguments=f"{events_dir} {name} {sleep} {exit_code} {fail_attempts} {fail_code} {alloc_mb}",
        **kwargs,
    )


def live_base_dir() -> Path:
    """Return the directory holding the live tests' session directories.

    Returns
    -------
    base : `pathlib.Path`
        `LIVE_TMPDIR_ENV_VAR` if set, else `DEFAULT_LIVE_DIR`.

    Raises
    ------
    ValueError
        If the directory is under /tmp, where DAGMan refuses to run a DAG
        (its node log would be there).
    """
    base = Path(os.environ.get(LIVE_TMPDIR_ENV_VAR) or DEFAULT_LIVE_DIR).resolve()
    tmp = Path("/tmp").resolve()
    if base == tmp or tmp in base.parents:
        raise ValueError(
            f"The live HTCondor tests can't run under /tmp ({base}): DAGMan refuses to run a DAG "
            f"whose node log is there. Set {LIVE_TMPDIR_ENV_VAR} to another directory."
        )
    return base


def live_keep_sessions() -> int:
    """Return how many sessions' runs to keep (`LIVE_KEEP_ENV_VAR`).

    Returns
    -------
    keep : `int`
        Number of sessions to keep, 0 for all.

    Raises
    ------
    ValueError
        If `LIVE_KEEP_ENV_VAR` isn't a non-negative integer.
    """
    value = os.environ.get(LIVE_KEEP_ENV_VAR, "").strip()
    if not value:
        return DEFAULT_KEEP_SESSIONS
    try:
        keep = int(value)
    except ValueError:
        keep = -1
    if keep < 0:
        raise ValueError(f"{LIVE_KEEP_ENV_VAR} must be a non-negative integer, not {value!r}")
    return keep


def make_session_name() -> str:
    """Make a new session directory name; names sort by start time.

    Returns
    -------
    name : `str`
        ``session_<YYYYmmddTHHMMSS>_<random hex>``.
    """
    return f"session_{datetime.now():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


def prune_live_sessions(base: Path, keep: int, current: str) -> list[Path]:
    """Remove all but the newest session directories.

    Only directories named like `make_session_name` names are considered, so
    other files under ``base`` (e.g., a shared directory) are never removed.

    Parameters
    ----------
    base : `pathlib.Path`
        Directory holding the session directories.
    keep : `int`
        Number of sessions to keep, counting ``current``; 0 keeps all.
    current : `str`
        Name of this session's directory, which is always kept.

    Returns
    -------
    removed : `list` [`pathlib.Path`]
        Session directories removed.
    """
    if keep == 0 or not base.is_dir():
        return []
    sessions = sorted(
        path for path in base.iterdir() if path.is_dir() and _SESSION_NAME_RE.fullmatch(path.name)
    )
    older = [path for path in sessions if path.name != current]
    removed = older[: max(len(older) - (keep - 1), 0)]
    for path in removed:
        shutil.rmtree(path, ignore_errors=True)
    return removed


def make_run_name(name: str) -> str:
    """Make a unique run name for a live test.

    Parameters
    ----------
    name : `str`
        Short name of what the run tests.

    Returns
    -------
    run_name : `str`
        ``LIVE_RUN_PREFIX``, ``name`` and a random suffix.
    """
    return f"{LIVE_RUN_PREFIX}{name}_{uuid.uuid4().hex[:8]}"


def make_workflow(name: str) -> GenericWorkflow:
    """Make an empty GenericWorkflow with the run attributes bps sets.

    Parameters
    ----------
    name : `str`
        Workflow name, also used as the run name.

    Returns
    -------
    gwf : `lsst.ctrl.bps.GenericWorkflow`
        The empty workflow.
    """
    gwf = GenericWorkflow(name)
    gwf.run_attrs.update(
        {
            "bps_isjob": "True",
            "bps_project": LIVE_PROJECT,
            "bps_campaign": "live_tests",
            "bps_run": name,
            "bps_operator": getpass.getuser(),
            "bps_payload": "live",
            "bps_runsite": "local",
        }
    )
    return gwf


def make_live_config(**overrides) -> BpsConfig:
    """Make a minimal BpsConfig on top of the plugin's own defaults.

    Parameters
    ----------
    **overrides
        Config values to add or replace.

    Returns
    -------
    config : `lsst.ctrl.bps.BpsConfig`
        Config for a live run.
    """
    values = {
        # As in ctrl_bps's defaults, job files go in jobs/<label>/...; the
        # report works out job labels from that directory.
        "subDirTemplate": "{label}",
        "bpsUseShared": True,
        "overwriteJobFiles": False,
        "profile": {},
        "attrs": {},
    }
    values.update(overrides)
    return BpsConfig(values, defaults=Config(HTC_DEFAULTS_URI))


@dataclasses.dataclass
class JobEvents:
    """What one job recorded about itself."""

    starts: list[float] = dataclasses.field(default_factory=list)
    ends: list[float] = dataclasses.field(default_factory=list)
    exit_codes: list[int] = dataclasses.field(default_factory=list)
    memory: list[int | None] = dataclasses.field(default_factory=list)
    """Slot memory (MB) of each attempt, None if unknown."""

    @property
    def attempts(self) -> int:
        return len(self.starts)

    @property
    def first_start(self) -> float:
        return min(self.starts)

    @property
    def last_end(self) -> float:
        return max(self.ends)


def read_events(events_dir: Path) -> dict[str, JobEvents]:
    """Read the events every job recorded, keyed by job name.

    Parameters
    ----------
    events_dir : `pathlib.Path`
        Directory the jobs wrote their events into.

    Returns
    -------
    events : `dict` [`str`, `JobEvents`]
        What each job recorded, keyed by job name.
    """
    events: dict[str, JobEvents] = {}
    for path in sorted(events_dir.glob("*.events")):
        job = events.setdefault(path.name.removesuffix(".events"), JobEvents())
        for line in path.read_text().splitlines():
            kind, _attempt, stamp, *extra = line.split()
            if kind == "start":
                job.starts.append(float(stamp))
                memory = extra[1] if len(extra) > 1 else "-"
                job.memory.append(None if memory == "-" else int(memory))
            elif kind == "end":  # pragma: no branch (the job script writes only these two)
                job.ends.append(float(stamp))
                job.exit_codes.append(int(extra[0]))
    return events


def read_job_env(events_dir: Path, job_name: str) -> dict[str, str] | None:
    """Return the `JOB_ENV_PREFIX` variables a job's last attempt saw.

    Parameters
    ----------
    events_dir : `pathlib.Path`
        Directory the jobs wrote their events into.
    job_name : `str`
        Name of the job.

    Returns
    -------
    env : `dict` [`str`, `str`] or `None`
        The variables, or `None` if the job never started.
    """
    path = events_dir / f"{job_name}.env"
    if not path.exists():
        return None
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line)


def read_holds(submit_path: Path, job_name: str) -> list[tuple[int, int]]:
    """Return (HoldReasonCode, HoldReasonSubCode) of each hold of a job.

    Parameters
    ----------
    submit_path : `pathlib.Path`
        Submit dir of the run.
    job_name : `str`
        Name of the job (its logs are ``<job_name>.<cluster>.log``).

    Returns
    -------
    holds : `list` [`tuple` [`int`, `int`]]
        Hold codes, in the order they happened.
    """
    holds: list[tuple[float, int, int]] = []
    for log in submit_path.rglob(f"{job_name}.*.log"):
        for event in JobEventLog(str(log)).events(stop_after=0):
            if event.type == JobEventType.JOB_HELD:
                holds.append(
                    (event.timestamp, int(event["HoldReasonCode"]), int(event.get("HoldReasonSubCode", 0)))
                )
    return [(code, subcode) for _, code, subcode in sorted(holds)]


@dataclasses.dataclass
class LiveRun:
    """Result of submitting and waiting for one live workflow."""

    name: str
    submit_path: Path
    run_id: str
    events_dir: Path
    elapsed: float
    report: WmsRunReport

    @property
    def state(self) -> WmsStates:
        # A report always has a state; UNKNOWN keeps a broken one readable.
        return self.report.state or WmsStates.UNKNOWN

    def events(self) -> dict[str, JobEvents]:
        return read_events(self.events_dir)

    def holds(self, job_name: str) -> list[tuple[int, int]]:
        """Return (HoldReasonCode, HoldReasonSubCode) of each hold of a job.

        Read from the job's own HTCondor event logs, so it shows which hold
        rule actually fired.

        Parameters
        ----------
        job_name : `str`
            Name of the job.

        Returns
        -------
        holds : `list` [`tuple` [`int`, `int`]]
            One (code, subcode) pair per hold.
        """
        return read_holds(self.submit_path, job_name)

    def describe(self) -> str:
        """Summarize the run for assertion messages.

        Returns
        -------
        description : `str`
            The summary, one item per line.
        """
        lines = [f"run {self.name} ({self.run_id}) in {self.submit_path}: {self.state.name}"]
        for job in self.report.jobs or []:
            lines.append(f"  {job.name} {job.label} {job.state.name}")
        return "\n".join(lines)


def _cancel_after_error(service: HTCondorService, run_id: str, name: str) -> None:  # pragma: no cover
    """Remove a DAG after a wait failed, timed out or was interrupted.

    A failure to remove it is logged, not raised, so it doesn't hide the
    exception the caller raises.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service the DAG was submitted with.
    run_id : `str`
        Id of the DAGMan job.
    name : `str`
        Name of the run, for the log messages.
    """
    try:
        service.cancel(run_id)
    except Exception:
        _LOG.exception("Could not remove DAG %s for %s; remove it with condor_rm", run_id, name)
    else:
        _LOG.warning("Removed DAG %s for %s after the wait failed or was interrupted", run_id, name)


def _wait_and_report(
    service: HTCondorService,
    name: str,
    submit_path: Path,
    run_id: str,
    events_dir: Path,
    start: float,
    timeout: float,
    poll: float,
) -> LiveRun:
    """Wait for a DAGMan job to leave the queue, then report on its run.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service to report through.
    name : `str`
        Name of the run.
    submit_path : `pathlib.Path`
        The run's submit directory.
    run_id : `str`
        The run's id (DAGMan job's cluster id).
    events_dir : `pathlib.Path`
        Directory the jobs write their events into.
    start : `float`
        `time.monotonic` value when the run was submitted.
    timeout : `float`
        Seconds after ``start`` to give up and cancel the run.
    poll : `float`
        Seconds between checks of the queue.

    Returns
    -------
    run : `LiveRun`
        The finished run.
    """
    cluster_id = int(float(run_id))
    schedd = Schedd(Collector().locate(DaemonTypes.Schedd))
    timed_out = False
    try:
        while schedd.query(constraint=f"ClusterId == {cluster_id}", projection=["JobStatus"]):
            if time.monotonic() - start > timeout:  # pragma: no cover
                timed_out = True
                break
            time.sleep(poll)
    except BaseException:  # pragma: no cover
        # Interrupted (Ctrl-C raises KeyboardInterrupt, which isn't an
        # Exception) or the query failed: remove the DAG so it doesn't keep
        # running after the tests stop.
        _cancel_after_error(service, run_id, name)
        raise
    if timed_out:  # pragma: no cover
        # Like the interrupt above: a failure to remove the DAG mustn't hide
        # the timeout.
        _cancel_after_error(service, run_id, name)
        raise TimeoutError(
            f"DAG {run_id} for {name} still in queue after {timeout}s; removed it (see the log). "
            f"Submit dir: {submit_path}"
        )
    elapsed = time.monotonic() - start

    reports, message = service.report(wms_workflow_id=str(submit_path))
    if len(reports) != 1:  # pragma: no cover
        raise RuntimeError(f"Expected one report for {submit_path}, got {len(reports)}: {message}")
    return LiveRun(name, submit_path, run_id, events_dir, elapsed, reports[0])


@dataclasses.dataclass
class SubmittedRun:
    """A submitted workflow that may still be running."""

    name: str
    submit_path: Path
    run_id: str
    events_dir: Path
    start: float
    """`time.monotonic` at submission."""


def submit_workflow(
    service: HTCondorService,
    config: BpsConfig,
    generic_workflow: GenericWorkflow,
    workdir: Path,
    events_dir: Path,
) -> SubmittedRun:
    """Prepare and submit a workflow without waiting for it.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service used to prepare and submit.
    config : `lsst.ctrl.bps.BpsConfig`
        Config for the run.
    generic_workflow : `lsst.ctrl.bps.GenericWorkflow`
        Workflow to run.
    workdir : `pathlib.Path`
        Directory in which the submit dir is made.
    events_dir : `pathlib.Path`
        Directory the jobs write their events into.

    Returns
    -------
    submitted : `SubmittedRun`
        Where and as what the workflow was submitted.
    """
    submit_path = workdir / "submit" / generic_workflow.name
    submit_path.mkdir(parents=True)
    config[".bps_defined.submitPath"] = str(submit_path)

    htc_workflow = service.prepare(config, generic_workflow, str(submit_path))
    start = time.monotonic()
    service.submit(htc_workflow)
    run_id = htc_workflow.run_id
    _LOG.info("Submitted %s as %s from %s", generic_workflow.name, run_id, submit_path)
    return SubmittedRun(generic_workflow.name, submit_path, run_id, events_dir, start)


def wait_for_run(
    service: HTCondorService, submitted: SubmittedRun, *, timeout: float = 600, poll: float = 2
) -> LiveRun:
    """Wait until a submitted DAG leaves the queue, then report on it.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service used to report (and to cancel on timeout).
    submitted : `SubmittedRun`
        The submitted workflow.
    timeout : `float`, optional
        Seconds since submission to wait before removing the DAG and raising.
    poll : `float`, optional
        Seconds between queue checks.

    Returns
    -------
    run : `LiveRun`
        Run information, including the bps report read from the submit dir.

    Raises
    ------
    TimeoutError
        If the DAG is still in the queue after ``timeout`` seconds; the DAG
        is removed first.
    """
    return _wait_and_report(
        service,
        submitted.name,
        submitted.submit_path,
        submitted.run_id,
        submitted.events_dir,
        submitted.start,
        timeout,
        poll,
    )


@contextlib.contextmanager
def cancel_on_error(service: HTCondorService, submitted: SubmittedRun) -> Iterator[None]:
    """Remove a submitted run's DAG if the code in the block fails.

    For the steps of a test between `submit_workflow` and `wait_for_run`
    (which removes the DAG itself if it times out or is interrupted): without
    it, a failed assert or query there would leave the DAG in the queue.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service the run was submitted with.
    submitted : `SubmittedRun`
        The run.

    Yields
    ------
    None
        Nothing; the block runs with the DAG removed if it raises.
    """
    try:
        yield
    except BaseException:
        _cancel_after_error(service, submitted.run_id, submitted.name)
        raise


def wait_for_start(
    service: HTCondorService, submitted: SubmittedRun, job_name: str, *, timeout: float = 180
) -> None:
    """Wait until a job of a submitted run has recorded its start.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service used to remove the DAG if the job doesn't start.
    submitted : `SubmittedRun`
        The submitted workflow.
    job_name : `str`
        Name of the job.
    timeout : `float`, optional
        Seconds to wait.

    Raises
    ------
    TimeoutError
        If the job hasn't started after ``timeout`` seconds; the DAG is
        removed first.
    """
    events_file = submitted.events_dir / f"{job_name}.events"
    deadline = time.monotonic() + timeout
    try:
        while not (events_file.exists() and events_file.read_text().startswith("start")):
            if time.monotonic() > deadline:  # pragma: no cover
                raise TimeoutError(
                    f"{job_name} of {submitted.name} didn't start within {timeout}s; removed DAG "
                    f"{submitted.run_id}"
                )
            time.sleep(1)
    except BaseException:  # pragma: no cover
        # Timed out, interrupted or failed: don't leave the DAG running.
        _cancel_after_error(service, submitted.run_id, submitted.name)
        raise


def submit_and_wait(
    service: HTCondorService,
    config: BpsConfig,
    generic_workflow: GenericWorkflow,
    workdir: Path,
    events_dir: Path,
    *,
    timeout: float = 600,
    poll: float = 2,
) -> LiveRun:
    """Prepare and submit a workflow, then wait until DAGMan leaves the queue.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service used to prepare, submit and report.
    config : `lsst.ctrl.bps.BpsConfig`
        Config for the run.
    generic_workflow : `lsst.ctrl.bps.GenericWorkflow`
        Workflow to run.
    workdir : `pathlib.Path`
        Directory in which the submit dir is made.
    events_dir : `pathlib.Path`
        Directory the jobs write their events into.
    timeout : `float`, optional
        Seconds to wait before removing the DAG and raising.
    poll : `float`, optional
        Seconds between queue checks.

    Returns
    -------
    run : `LiveRun`
        Run information, including the bps report read from the submit dir.

    Raises
    ------
    TimeoutError
        If the DAG is still in the queue after ``timeout`` seconds; the DAG
        is removed with condor_rm first.
    """
    submitted = submit_workflow(service, config, generic_workflow, workdir, events_dir)
    return wait_for_run(service, submitted, timeout=timeout, poll=poll)


def restart_and_wait(
    service: HTCondorService, run: LiveRun, *, timeout: float = 600, poll: float = 2
) -> LiveRun:
    """Restart a finished run from its submit dir and wait for it again.

    Parameters
    ----------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service used to restart and report.
    run : `LiveRun`
        The earlier, failed run.
    timeout : `float`, optional
        Seconds to wait before removing the DAG and raising.
    poll : `float`, optional
        Seconds between queue checks.

    Returns
    -------
    run : `LiveRun`
        The restarted run.

    Raises
    ------
    RuntimeError
        If the restart was refused.
    TimeoutError
        If the DAG is still in the queue after ``timeout`` seconds.
    """
    start = time.monotonic()
    run_id, _, message = service.restart(str(run.submit_path))
    if run_id is None:  # pragma: no cover
        raise RuntimeError(f"Restart of {run.submit_path} failed: {message}")
    _LOG.info("Restarted %s as %s", run.name, run_id)
    return _wait_and_report(service, run.name, run.submit_path, run_id, run.events_dir, start, timeout, poll)


EXACT_SLOT_REQUIREMENTS = "TARGET.DynamicSlot =!= true || TARGET.Memory <= MY.RequestMemory"
"""Requirements that keep a job out of bigger reused dynamic slots.

The schedd reuses claims: a job may land in a bigger dynamic slot left by an
earlier job of the same user (e.g. another test), and the cgroup limit is
the slot's size, not request_memory. Jobs that must hit their own
request_memory take only dynamic slots no bigger than the request (the
requests in the live tests are multiples of 128 MB, so HTCondor's rounding
doesn't matter).
"""

# The probe job: pick python as the live jobs do, then run _ALLOC_SCRIPT.
_PROBE_SCRIPT = """\
#!/bin/bash
# Usage: probe.sh <alloc_mb>
@PICK_PYTHON@
pick_python || exit @NO_PYTHON_EXIT_CODE@
exec "$python" alloc.py "$1"
"""

# Allocate, then say so and stay alive a little.  "allocated" in its output
# tells a pool that let it through from a broken probe, and the sleep gives
# enforcement that polls memory usage a chance to act.
_ALLOC_SCRIPT = """\
import sys
import time

data = bytearray(b"x") * (int(sys.argv[1]) * 2**20)  # touches every page
print("allocated", len(data) // 2**20, "MB", flush=True)
time.sleep(5)
"""

_MEMORY_PARAMS = (
    "CGROUP_MEMORY_LIMIT_POLICY",
    "BASE_CGROUP",
    "CREATE_CGROUP_WITHOUT_ROOT",
    "CGROUP_IGNORE_CACHE_MEMORY",
    "DISABLE_SWAP_FOR_JOB",
)


@dataclasses.dataclass
class MemoryProbe:
    """Result of `probe_memory_enforcement`."""

    enforced: bool
    """Whether HTCondor held the job for exceeding its memory."""

    started: bool
    """Whether the job started running.

    If not, nothing is known about memory enforcement.
    """

    hold_code: int | None
    hold_subcode: int | None
    hold_reason: str
    outcome: str
    """What happened to the probe job, in words."""

    config: dict[str, str]
    """Memory-related config of this machine's HTCondor."""

    def describe(self) -> str:
        """Explain the result, with what to check if not enforced.

        Returns
        -------
        description : `str`
            The outcome and the pool's memory settings, one item per line.
        """
        lines = [f"Memory probe: {self.outcome}"]
        if self.hold_code is not None:
            lines.append(f"  hold {self.hold_code}/{self.hold_subcode}: {self.hold_reason}")
        lines.extend(f"  {key} = {value}" for key, value in self.config.items())
        if not self.started:
            lines.append(
                "  The probe job never started, so this says nothing about memory enforcement.  "
                "Check that the pool has a free slot for a 1-CPU job (condor_q -better-analyze)."
            )
        elif not self.enforced:
            lines.append(
                "  HTCondor didn't hold a job that used more memory than it requested. Check that "
                "the execute nodes track jobs in cgroups (StarterLog: 'Creating cgroup ...', "
                "'was OOM killed') and that CGROUP_MEMORY_LIMIT_POLICY is hard or custom."
            )
        return "\n".join(lines)


def probe_memory_enforcement(
    directory: Path, *, request_mb: int = 128, alloc_mb: int = 512, timeout: float = 180
) -> MemoryProbe:
    """Check that the pool holds a job that exceeds its requested memory.

    Submits one plain job (no DAG, none of the plugin's hold rules) that
    allocates ``alloc_mb`` with ``request_memory = request_mb``. On a pool
    that enforces memory, HTCondor holds it with HoldReasonCode 34. The job
    takes only a slot no bigger than its request
    (`EXACT_SLOT_REQUIREMENTS`), so a reused bigger claim can't hide the
    enforcement.

    Parameters
    ----------
    directory : `pathlib.Path`
        Directory for the probe's files (not under /tmp).
    request_mb : `int`, optional
        Memory requested.
    alloc_mb : `int`, optional
        Memory the job allocates.
    timeout : `float`, optional
        Seconds to wait for the job to start, and again, once it has
        started, for it to be held or to finish.

    Returns
    -------
    probe : `MemoryProbe`
        What happened.

    Raises
    ------
    RuntimeError
        If the probe job failed without allocating, or was held for
        something other than its memory (a broken probe, not a pool without
        memory enforcement).
    """
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "alloc.py").write_text(_ALLOC_SCRIPT)
    probe_script = directory / "probe.sh"
    probe_script.write_text(fill_job_script(_PROBE_SCRIPT))
    probe_script.chmod(probe_script.stat().st_mode | stat.S_IXUSR)
    config = {key: str(htcondor2.param.get(key, "<not set>")) for key in _MEMORY_PARAMS}
    submit = Submit(
        {
            "universe": "vanilla",
            "executable": str(probe_script),
            "arguments": str(alloc_mb),
            "transfer_executable": "False",
            "should_transfer_files": "NO",
            "request_memory": str(request_mb),
            "request_cpus": "1",
            "requirements": EXACT_SLOT_REQUIREMENTS,
            "initialdir": str(directory),
            "output": "probe.$(Cluster).out",
            "error": "probe.$(Cluster).err",
            "log": "probe.$(Cluster).log",
            "batch_name": make_run_name("memory_probe"),
            "+bps_project": f'"{LIVE_PROJECT}"',
        }
    )
    schedd = Schedd(Collector().locate(DaemonTypes.Schedd))
    cluster_id = schedd.submit(compat_submit_ad(submit), itemdata=None).cluster()  # as lssthtc does
    constraint = f"ClusterId == {cluster_id}"
    projection = ["JobStatus", "NumJobStarts", "HoldReasonCode", "HoldReasonSubCode", "HoldReason"]
    start = time.monotonic()
    started = False
    try:
        while True:
            ads = schedd.query(constraint=constraint, projection=projection)
            if not ads:  # pragma: no cover
                out = directory / f"probe.{cluster_id}.out"
                if "allocated" not in (out.read_text() if out.exists() else ""):
                    err = directory / f"probe.{cluster_id}.err"
                    raise RuntimeError(
                        f"Memory probe job {cluster_id} failed before allocating; see {err}:\n"
                        + (err.read_text()[-2000:] if err.exists() else "")
                    )
                return MemoryProbe(
                    False,
                    True,
                    None,
                    None,
                    "",
                    f"job {cluster_id} allocated {alloc_mb} MB and finished",
                    config,
                )
            ad = ads[0]
            if ad.get("JobStatus") == 5:
                # cover-note: only if the pool enforces memory.
                code = ad.get("HoldReasonCode")
                subcode = ad.get("HoldReasonSubCode")
                if code != HTC_JOB_OUT_OF_RESOURCES:  # pragma: no cover
                    raise RuntimeError(
                        f"Memory probe job {cluster_id} was held, but not for its memory "
                        f"({code}/{subcode}: {ad.get('HoldReason', '')}); see {directory}"
                    )
                return MemoryProbe(
                    True,
                    ad.get("NumJobStarts", 0) > 0,
                    code,
                    subcode,
                    ad.get("HoldReason", ""),
                    f"job {cluster_id} held",
                    config,
                )
            if not started and ad.get("NumJobStarts", 0) > 0:  # pragma: no cover
                # Time the run separately from the wait for a slot. Not
                # always reached: a probe held within one poll skips it.
                started = True
                start = time.monotonic()
            if time.monotonic() - start > timeout:  # pragma: no cover
                outcome = (
                    f"job {cluster_id} not held {timeout}s after it started"
                    if started
                    else f"job {cluster_id} didn't start within {timeout}s"
                )
                return MemoryProbe(False, started, None, None, "", outcome, config)
            time.sleep(1)
    finally:
        schedd.act(htcondor2.JobAction.Remove, constraint)
