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

"""Tests that run real workflows on a live HTCondor pool.

Skipped unless ``CTRL_BPS_HTCONDOR_LIVE_TESTS`` is set (so a plain test
run never submits jobs to a real pool), and skipped with the reason when no
schedd can be reached (like daf_butler's tests skip without Postgres). Use
``pytest -rs`` to see why tests were skipped. A pool that is reachable but
doesn't enforce memory limits fails the cgroup memory tests instead (on a
pool without Linux execute nodes they skip).

Run them with the rest of the tests (``tests/SConscript`` forwards the
variables the live tests need)::

    CTRL_BPS_HTCONDOR_LIVE_TESTS=1 scons

or on their own, for example::

    CTRL_BPS_HTCONDOR_LIVE_TESTS=1 pytest -v tests/test_live_htcondor.py

Runs are written under ``tests/.live_runs/<session>/`` (git-ignored), one
directory per pytest session; the runs of the last 3 sessions are kept, passed
or failed, for debugging (``CTRL_BPS_HTCONDOR_LIVE_KEEP_SESSIONS`` changes
that, 0 keeps all; ``scons --clean`` removes them). Set
``CTRL_BPS_HTCONDOR_LIVE_TMPDIR`` to use another directory, e.g. one the
execute nodes can see if the pool isn't on this machine. It must not be under
/tmp, which DAGMan refuses. See ``conftest.py``.
"""

import getpass
import json
import os
import re
import subprocess
import sys
import textwrap
import time
import uuid
from pathlib import Path

import htcondor2
import pytest

from lsst.ctrl.bps import GenericWorkflowGroup, WmsStates
from lsst.ctrl.bps.htcondor import HTCondorService
from lsst.ctrl.bps.htcondor.constants import (
    BPS_EXIT_HOLD_CODE,
    BPS_EXIT_HOLD_SUBCODE,
    HTC_JOB_OUT_OF_RESOURCES,
    HTC_MEMORY_HOLD_SUBCODES,
)

from .htc_live_utils import (
    EXACT_SLOT_REQUIREMENTS,
    JOB_ENV_PREFIX,
    LIVE_ENV_VAR,
    LIVE_SESSION_KEY,
    cancel_on_error,
    describe_versions,
    execute_node_systems,
    live_base_dir,
    live_tests_enabled,
    make_job,
    make_live_config,
    make_run_name,
    make_workflow,
    ping_schedd,
    probe_memory_enforcement,
    read_job_env,
    restart_and_wait,
    submit_and_wait,
    submit_workflow,
    wait_for_run,
    wait_for_start,
    write_job_script,
)

pytestmark = [
    pytest.mark.htcondor_live,
    pytest.mark.skipif(not live_tests_enabled(), reason=f"set {LIVE_ENV_VAR} to run live HTCondor tests"),
]


@pytest.fixture(scope="session")
def live_session_dir(pytestconfig) -> Path:
    """Return this pytest session's directory for runs (see conftest.py).

    Parameters
    ----------
    pytestconfig : `pytest.Config`
        The pytest config (pytest fixture).

    Returns
    -------
    session_dir : `pathlib.Path`
        The directory, created if needed.
    """
    session_dir = live_base_dir() / pytestconfig.stash[LIVE_SESSION_KEY]
    session_dir.mkdir(parents=True, exist_ok=True)
    return session_dir


@pytest.fixture(scope="module")
def live_service():
    """Return an HTCondorService, or skip if no schedd can be reached.

    Returns
    -------
    service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the pool.
    """
    try:
        ping_schedd()
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"no reachable HTCondor schedd: {exc}")
    print(f"\nLive HTCondor tests using {describe_versions()}")
    return HTCondorService(make_live_config())


@pytest.fixture
def live_dirs(request, live_session_dir):
    """Make a work dir (submit dirs, job script) and an events dir.

    Parameters
    ----------
    request : `pytest.FixtureRequest`
        The requesting test (pytest fixture).
    live_session_dir : `pathlib.Path`
        This session's directory for runs (fixture).

    Returns
    -------
    dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script.
    """
    base = live_session_dir
    safe_name = re.sub(r"[^\w.-]", "_", request.node.name)  # no [] from parametrize
    workdir = base / f"{safe_name}_{uuid.uuid4().hex[:8]}"
    workdir.mkdir(parents=True)
    events_dir = workdir / "events"
    events_dir.mkdir()
    return workdir, events_dir, write_job_script(workdir)


def _assert_ran_once_and_succeeded(events, names):
    """Check that exactly the named jobs ran, once each, and exited 0.

    Parameters
    ----------
    events : `dict` [`str`, `JobEvents`]
        What each job recorded about itself.
    names : `~collections.abc.Iterable` [`str`]
        The jobs that should have run.
    """
    assert set(events) == set(names), f"jobs that ran: {sorted(events)}"
    bad = {name: e.exit_codes for name, e in events.items() if e.attempts != 1 or e.exit_codes != [0]}
    assert not bad, f"jobs without exactly one attempt that exited 0 (exit codes): {bad}"


def _assert_ran_after(events, before, after):
    """Check that the later jobs started only after the earlier ones ended.

    Parameters
    ----------
    events : `dict` [`str`, `JobEvents`]
        What each job recorded about itself.
    before, after : `~collections.abc.Iterable` [`str`]
        Names of the earlier and later jobs.
    """
    last_end = max(events[name].last_end for name in before)
    first_start = min(events[name].first_start for name in after)
    assert last_end <= first_start, f"a job of {sorted(after)} started before all of {sorted(before)} ended"


def _assert_report_succeeded(run, names):
    """Check that the run's report lists exactly the named jobs, all succeeded.

    The report should show the payload jobs only, not the nodes the plugin
    or ctrl_bps add (noops, group subdags, group status checks).

    Parameters
    ----------
    run : `LiveRun`
        The finished run.
    names : `~collections.abc.Iterable` [`str`]
        The jobs the report should list.
    """
    assert run.state == WmsStates.SUCCEEDED, run.describe()
    jobs = {job.name: job.state for job in run.report.jobs or []}
    assert jobs == dict.fromkeys(names, WmsStates.SUCCEEDED), run.describe()


def test_chain_with_final_succeeds(live_service, live_dirs):
    """A 3-job chain plus a final job runs in order and reports SUCCEEDED.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("chain"))
    prev = None
    for label in ("label1", "label2", "label3"):
        job = make_job(f"{label}_job", label, script, events_dir, sleep=1)
        gwf.add_job(job, [prev] if prev else None, None)
        prev = job.name
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    order = ["label1_job", "label2_job", "label3_job", "finalJob"]
    # From the jobs' own events (not HTCondor or bps): every job that should
    # run ran, and in order.
    _assert_ran_once_and_succeeded(events, order)
    for before, after in zip(order[:-1], order[1:], strict=True):
        _assert_ran_after(events, [before], [after])
    # What the run's report says about it.
    _assert_report_succeeded(run, order)


@pytest.mark.parametrize("blocking", [True, False], ids=["blocking", "nonblocking"])
def test_group_dependency_order(live_service, live_dirs, blocking):
    """Jobs in a group run only after every job in its parent group ends.

    ctrl_bps builds the groups (``implementation: group``), one per ``visit``
    value, with no job-level edges between them; the only thing ordering them
    is the group-to-group dependency, which the plugin turns into a
    dependency between subdags.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    blocking : `bool`
        Whether the groups are blocking.
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name(f"groups_{'b' if blocking else 'nb'}"))
    visits = (1, 2)
    # Two independent jobs per visit, so a parallel start would be visible.
    visit_jobs = [[f"v{visit}_job{i}" for i in (1, 2)] for visit in visits]
    for visit, names in zip(visits, visit_jobs, strict=True):
        for name in names:
            gwf.add_job(make_job(name, "label1", script, events_dir, sleep=3, tags={"visit": visit}))
    # ctrl_bps moves this edge from the last visit's jobs to their group.
    gwf.add_job(make_job("after_groups", "label2", script, events_dir), visit_jobs[-1], None)
    gwf.add_special_job_ordering(
        {
            "order1": {
                "implementation": "group",
                "ordering_type": "sort",
                "labels": "label1",
                "dimensions": "visit",
                "blocking": blocking,
            }
        }
    )

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    all_jobs = [*(name for names in visit_jobs for name in names), "after_groups"]
    # From the jobs' own events (not HTCondor or bps): every job that should
    # run ran, and in order.
    _assert_ran_once_and_succeeded(events, all_jobs)
    _assert_ran_after(events, visit_jobs[0], visit_jobs[1])
    _assert_ran_after(events, visit_jobs[1], ["after_groups"])
    # What the run's report says about it.
    _assert_report_succeeded(run, all_jobs)


def test_noop_ordering(live_service, live_dirs):
    """Noop ordering (``implementation: noop``) runs one visit at a time.

    ctrl_bps adds noop nodes between the jobs of consecutive ``visit``
    values; the plugin turns them into DAGMan NOOP nodes, which run nothing.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("noop"))
    visits = (1, 2, 3)
    for visit in visits:
        # Two independent jobs per visit, so a parallel start would be visible.
        for i in (1, 2):
            gwf.add_job(
                make_job(f"v{visit}_job{i}", "label1", script, events_dir, sleep=2, tags={"visit": visit})
            )
    gwf.add_special_job_ordering(
        {
            "order1": {
                "implementation": "noop",
                "ordering_type": "sort",
                "labels": "label1",
                "dimensions": "visit",
            }
        }
    )
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    visit_jobs = [[f"v{visit}_job{i}" for i in (1, 2)] for visit in visits]
    all_jobs = [*(name for names in visit_jobs for name in names), "finalJob"]
    # From the jobs' own events (not HTCondor or bps): every job that should
    # run ran, and in order.
    _assert_ran_once_and_succeeded(events, all_jobs)
    for before, after in zip(visit_jobs[:-1], visit_jobs[1:], strict=True):
        _assert_ran_after(events, before, after)
    _assert_ran_after(events, visit_jobs[-1], ["finalJob"])
    # What the run's report says about it (no noop nodes).
    _assert_report_succeeded(run, all_jobs)


def test_failure_blocks_children_and_runs_final(live_service, live_dirs):
    """A failed job keeps its child from running; the final job still runs.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("fail"))
    gwf.add_job(make_job("good", "label1", script, events_dir))
    gwf.add_job(make_job("bad", "label2", script, events_dir, exit_code=3), ["good"], None)
    gwf.add_job(make_job("child_of_bad", "label3", script, events_dir), ["bad"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.FAILED, run.describe()
    assert events["bad"].exit_codes == [3]
    assert "child_of_bad" not in events
    assert "finalJob" in events
    assert events["bad"].last_end <= events["finalJob"].first_start


def test_retries_until_success(live_service, live_dirs):
    """A failing job is rerun, up to ``number_of_retries``, until it succeeds.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("retry"))
    gwf.add_job(make_job("flaky", "label1", script, events_dir, fail_attempts=2, number_of_retries=3))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.SUCCEEDED, run.describe()
    assert events["flaky"].attempts == 3
    assert events["flaky"].exit_codes == [1, 1, 0]


def test_ping(live_service):
    """`HTCondorService.ping` succeeds against the pool.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    """
    status, message = live_service.ping(None)
    assert status == 0, message


@pytest.mark.parametrize(
    "collector_host",
    [
        pytest.param("nosuchhost.invalid", id="cannot_locate"),
        pytest.param(
            "127.0.0.1:1",
            id="cannot_connect",
            marks=pytest.mark.xfail(
                strict=True,
                raises=AssertionError,
                reason="Plugin bug: ping looks for 'failed to connect', but the bindings say "
                "'Unable to connect to daemon.' (24.0) or '... the remote daemon.' (25.0), "
                "so the message is empty.",
            ),
        ),
    ],
)
def test_ping_failure(live_service, collector_host):
    """`HTCondorService.ping` fails and names the service it can't use.

    ``nosuchhost.invalid`` can't be looked up; nothing listens on
    ``127.0.0.1:1``.

    The ``cannot_connect`` case is a strict xfail: ping doesn't recognize
    the bindings' "can't connect" message, so its message is empty (plugin
    bug).

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture; skips if there's none).
    collector_host : `str`
        ``COLLECTOR_HOST`` for the ping.
    """
    # Ping has to see a collector it can't use. HTCondor reads its config
    # (here _CONDOR_COLLECTOR_HOST) once per process, and changing it in this
    # process would also break the other tests this worker runs. So each run
    # of test_ping_failure (one per collector_host) runs ping in a new Python
    # process, using this script, which prints its (status, message) as JSON.
    ping_script = textwrap.dedent(
        """\
        import json
        from lsst.ctrl.bps import BpsConfig
        from lsst.ctrl.bps.htcondor import HTCondorService
        print(json.dumps(HTCondorService(BpsConfig({})).ping(None)))
        """
    )
    env = {**os.environ, "_CONDOR_COLLECTOR_HOST": collector_host}
    result = subprocess.run(
        [sys.executable, "-c", ping_script],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    status, message = json.loads(result.stdout.splitlines()[-1])

    assert status == 1, (status, message)
    # The schedd may or may not be found through the collector, depending on
    # the pool's config, so either service may be the one named.
    assert re.fullmatch(r"\w.* (Schedd|Collector) service\.", message), repr(message)


def test_final_job_failure(live_service, live_dirs):
    """A failing final job fails a run whose other jobs all succeeded.

    The final job gets submit-file retries (``max_retries``) like any other
    job, and the run fails only after its last attempt.
    Memory retries of the final job: see `test_final_job_memory_scaling`.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("final_fail"))
    gwf.add_job(make_job("good", "label1", script, events_dir))
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir, exit_code=3, number_of_retries=1))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.FAILED, run.describe()
    assert events["good"].exit_codes == [0]
    assert events["finalJob"].exit_codes == [3, 3]
    states = {job.name: job.state for job in run.report.jobs or []}
    assert states.get("good") == WmsStates.SUCCEEDED, run.describe()
    assert states.get("finalJob") == WmsStates.FAILED, run.describe()


@pytest.mark.parametrize(
    "sub_dir_template",
    [
        pytest.param("{label}", id="label_first"),
        pytest.param(
            "other/{label}",
            id="label_not_first",
            marks=pytest.mark.xfail(
                strict=True,
                raises=AssertionError,
                reason="Plugin bug: the report takes a job's label from the first directory "
                "under jobs/ in the DAG file, so it is wrong unless subDirTemplate starts with "
                "{label}.",
            ),
        ),
    ],
)
def test_report_labels(live_service, live_dirs, sub_dir_template):
    """The report gives each job its label from the workflow.

    That holds even when ``subDirTemplate`` doesn't start with ``{label}``.
    The ``label_not_first`` case is a strict xfail: the report takes the
    label from the first directory under ``jobs/`` (plugin bug).

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    sub_dir_template : `str`
        Value of ``subDirTemplate``.
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("labels"))
    gwf.add_job(make_job("first", "label1", script, events_dir))
    gwf.add_job(make_job("second", "label2", script, events_dir), ["first"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    config = make_live_config(subDirTemplate=sub_dir_template)
    run = submit_and_wait(live_service, config, gwf, workdir, events_dir)

    assert run.state == WmsStates.SUCCEEDED, run.describe()
    labels = {job.name: job.label for job in run.report.jobs or []}
    assert labels == {"first": "label1", "second": "label2", "finalJob": "finalJob"}, run.describe()


def test_no_retries(live_service, live_dirs):
    """With ``number_of_retries`` 0 a failing job runs once.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("no_retry"))
    gwf.add_job(make_job("flaky", "label1", script, events_dir, fail_attempts=1, number_of_retries=0))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.FAILED, run.describe()
    assert events["flaky"].exit_codes == [1]


# How the plugin passes a job's environment, depending on bpsMakeCommand: in
# the submit file's ``environment`` (bpsUseHTCEnvironment, the default when
# bpsMakeCommand is true) or as exports in the ``bash -c`` command it builds
# from payloadCommand. (In a normal bps run with bpsMakeCommand true, ctrl_bps
# also writes the exports into the job's own script; that isn't the plugin's.)
_EXPORTS_CONFIG = {"bpsMakeCommand": False, "payloadCommand": "{gwjobExports} {gwjobCommand}"}


@pytest.mark.parametrize(
    ("config_values", "spaced"),
    [
        pytest.param({}, True, id="htc_environment"),
        pytest.param(_EXPORTS_CONFIG, False, id="exports"),
        pytest.param(
            _EXPORTS_CONFIG,
            True,
            id="exports_spaced",
            marks=pytest.mark.xfail(
                strict=True,
                raises=AssertionError,
                reason="Plugin bug: the exports are single-quoted inside the single-quoted "
                "bash -c argument, so a value with a space splits the command; the job's "
                "executable never runs and the job still exits 0.",
            ),
        ),
    ],
)
def test_job_environment(monkeypatch, live_service, live_dirs, config_values, spaced):
    """A job's environment values reach the job, the final job's too.

    Covers a plain value, optionally one with a space, and, in the submit
    file, a ``<ENV:...>`` reference (which takes its value at submit time).

    The ``exports_spaced`` case is a strict xfail: a value with a space
    breaks the exports in the job's ``bash -c`` command (plugin bug).

    Parameters
    ----------
    monkeypatch : `pytest.MonkeyPatch`
        Sets the variable the ``<ENV:...>`` reference reads (pytest fixture).
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    config_values : `dict` [`str`, `~typing.Any`]
        Config values selecting how the environment is passed.
    spaced : `bool`
        Whether to include a value with a space.
    """
    workdir, events_dir, script = live_dirs
    plain, spaced_name, ref = (f"{JOB_ENV_PREFIX}{n}" for n in ("PLAIN", "SPACED", "REF"))
    monkeypatch.setenv(f"{JOB_ENV_PREFIX}SUBMIT_SIDE", "from_submit")
    job_env = {plain: "one"}
    if spaced:
        job_env[spaced_name] = "two words"
    expected = dict(job_env)
    if not config_values:
        job_env[ref] = f"<ENV:{JOB_ENV_PREFIX}SUBMIT_SIDE>"
        expected[ref] = "from_submit"
    gwf = make_workflow(make_run_name("env"))
    gwf.add_job(make_job("job", "label1", script, events_dir, environment=job_env))
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir, environment={plain: "final"}))

    run = submit_and_wait(live_service, make_live_config(**config_values), gwf, workdir, events_dir)

    assert run.state == WmsStates.SUCCEEDED, run.describe()
    job_seen = read_job_env(events_dir, "job")
    assert job_seen is not None, "the job's executable never ran"
    assert {k: job_seen.get(k) for k in expected} == expected
    final_seen = read_job_env(events_dir, "finalJob") or {}
    assert final_seen.get(plain) == "final"


@pytest.mark.parametrize("overwrite", [True, False], ids=["overwrite", "keep"])
def test_overwrite_job_files(live_service, live_dirs, overwrite):
    """``overwriteJobFiles`` decides whether retries overwrite job output.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    overwrite : `bool`
        Value of ``overwriteJobFiles``.
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name(f"overwrite_{overwrite}"))
    gwf.add_job(make_job("flaky", "label1", script, events_dir, fail_attempts=2, number_of_retries=2))

    config = make_live_config(overwriteJobFiles=overwrite)
    run = submit_and_wait(live_service, config, gwf, workdir, events_dir)

    assert run.state == WmsStates.SUCCEEDED, run.describe()
    outputs = sorted(run.submit_path.rglob("flaky.*.out"))
    contents = [path.read_text() for path in outputs]
    if overwrite:
        assert len(outputs) == 1, outputs
        assert "attempt 3" in contents[0] and "attempt 1" not in contents[0], contents
    else:
        assert len(outputs) == 3, outputs
        assert sorted(c.strip() for c in contents) == ["attempt 1", "attempt 2", "attempt 3"], contents


@pytest.mark.xfail(
    strict=True,
    raises=TypeError,
    reason="Plugin bug: prepare_utils makes abort_dag_on and abort_exit separate values, "
    "but the DAG writer (lssthtc) expects abort_dag_on to be a dict holding both.",
)
def test_abort_on_value(live_service, live_dirs):
    """``abort_on_value`` stops the whole DAG when a job exits with it.

    The aborting job's child never runs and a running sibling is removed;
    the final job still runs.

    A strict xfail: the submit fails because the plugin passes
    ``abort_on_value`` to the DAG writer in the wrong form (plugin bug).

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("abort"))
    gwf.add_job(make_job("sibling", "label1", script, events_dir, sleep=120))
    gwf.add_job(
        make_job(
            "aborter",
            "label1",
            script,
            events_dir,
            sleep=5,
            exit_code=7,
            abort_on_value=7,
            abort_return_value=3,
        )
    )
    gwf.add_job(make_job("child_of_aborter", "label2", script, events_dir), ["aborter"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    # cover-note: strict xfail: the submit raises (plugin bug).
    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.FAILED, run.describe()
    assert events["aborter"].exit_codes == [7]
    assert "child_of_aborter" not in events
    assert not events.get("sibling") or not events["sibling"].ends, "sibling should have been removed"
    assert "finalJob" in events


def test_cancel(live_service, live_dirs):
    """Cancelling a running run removes its jobs; only the final job runs.

    DAGMan still runs the final node after the DAG is removed (so it can
    record what happened); its POST script then reports the removal. The
    test cancels once, so the final job runs to completion.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("cancel"))
    gwf.add_job(make_job("long", "label1", script, events_dir, sleep=300))
    gwf.add_job(make_job("child_of_long", "label2", script, events_dir), ["long"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    submitted = submit_workflow(live_service, make_live_config(), gwf, workdir, events_dir)
    with cancel_on_error(live_service, submitted):
        wait_for_start(live_service, submitted, "long")
        deleted, message = live_service.cancel(submitted.run_id)
        assert deleted, message
    run = wait_for_run(live_service, submitted)
    events = run.events()

    assert run.state == WmsStates.DELETED, run.describe()
    assert not events["long"].ends, "long should have been removed while running"
    assert "child_of_long" not in events
    assert events["finalJob"].exit_codes == [0]
    states = {job.name: job.state for job in run.report.jobs or []}
    assert states == {
        "long": WmsStates.DELETED,
        "child_of_long": WmsStates.PRUNED,
        "finalJob": WmsStates.SUCCEEDED,
    }, run.describe()


def test_status(live_service, live_dirs):
    """`HTCondorService.get_status` gives the run's state by id and by path.

    Checked while the run's job is running and after the run has succeeded.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("status"))
    gwf.add_job(make_job("job", "label1", script, events_dir, sleep=15))
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    submitted = submit_workflow(live_service, make_live_config(), gwf, workdir, events_dir)
    path = str(submitted.submit_path)
    with cancel_on_error(live_service, submitted):
        wait_for_start(live_service, submitted, "job")
        running = {
            "by_id": live_service.get_status(submitted.run_id)[0],
            "by_path": live_service.get_status(path)[0],
        }
    run = wait_for_run(live_service, submitted)
    finished = {
        "by_id": live_service.get_status(submitted.run_id)[0],
        "by_path": live_service.get_status(path)[0],
    }

    assert run.state == WmsStates.SUCCEEDED, run.describe()
    assert running == dict.fromkeys(running, WmsStates.RUNNING)
    assert finished == dict.fromkeys(finished, WmsStates.SUCCEEDED)


def test_list_submitted_jobs(live_service, live_dirs):
    """`HTCondorService.list_submitted_jobs` shows a run's DAG while queued.

    Looked up by id, by submit path and by user while the run's job is
    running: only the DAG is listed, not its jobs. With no id and no user,
    nothing is listed, so a bare ``bps cancel`` cancels nothing. Once the run
    is done and the DAG has left the queue, it is no longer listed, by id or
    by path.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("listing"))
    gwf.add_job(make_job("job", "label1", script, events_dir, sleep=15))
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    submitted = submit_workflow(live_service, make_live_config(), gwf, workdir, events_dir)
    path = str(submitted.submit_path)
    # A listed id is the DAG's local id ("1234.0") or its global id
    # ("<schedd>#1234.0#<time>").
    cluster = int(float(submitted.run_id))

    def is_the_dag(listed_id):
        return listed_id in (submitted.run_id, f"{cluster}.0") or f"#{cluster}.0#" in listed_id

    with cancel_on_error(live_service, submitted):
        wait_for_start(live_service, submitted, "job")
        # While the run's job is running (the DAG is in the queue).
        queued_by_id = live_service.list_submitted_jobs(wms_id=submitted.run_id)
        queued_by_path = live_service.list_submitted_jobs(wms_id=path)
        queued_by_user = live_service.list_submitted_jobs(user=getpass.getuser())
        queued_no_filter = live_service.list_submitted_jobs()
    run = wait_for_run(live_service, submitted)
    # wait_for_run returns once the DAG has left the queue.
    gone_by_id = live_service.list_submitted_jobs(wms_id=submitted.run_id)
    gone_by_path = live_service.list_submitted_jobs(wms_id=path)

    assert run.state == WmsStates.SUCCEEDED, run.describe()
    for listed in (queued_by_id, queued_by_path):
        assert len(listed) == 1 and is_the_dag(listed[0]), listed
    assert any(is_the_dag(job_id) for job_id in queued_by_user), queued_by_user
    assert queued_no_filter == []
    assert gone_by_id == []
    assert gone_by_path == []


def test_report_by_id_and_path(live_service, live_dirs):
    """A finished run's report is the same by run id and by submit path.

    By id, the report comes from the schedd's queue and history merged with
    the submit dir's files; by path, from those files alone. Once the DAG
    has left the queue neither changes, so they can be read one after the
    other. Needs a pool that keeps job history.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("report_ids"))
    gwf.add_job(make_job("good", "label1", script, events_dir))
    gwf.add_job(make_job("bad", "label2", script, events_dir, exit_code=3), ["good"], None)
    gwf.add_job(make_job("child_of_bad", "label3", script, events_dir), ["bad"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    # What a report by id and by path should agree on.
    def summary(report):
        return {
            "state": report.state,
            "counts": dict(report.job_state_counts or {}),
            "jobs": {job.name: (job.label, job.state) for job in report.jobs or []},
        }

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    reports, message = live_service.report(wms_workflow_id=run.run_id, hist=1)

    assert run.state == WmsStates.FAILED, run.describe()
    assert len(reports) == 1, message
    assert summary(reports[0]) == summary(run.report)


@pytest.mark.parametrize("in_group", [False, True], ids=["plain", "in_group"])
def test_restart_after_failure(live_service, live_dirs, in_group):
    """Restarting a failed run reruns only what didn't succeed.

    The failing job succeeds on its second attempt, so the restarted run
    finishes. In the group case the failure is inside a subdag, which
    exercises the plugin's rescue-file handling for subdags.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    in_group : `bool`
        Whether the failing job is inside a group.
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name(f"restart_{'group' if in_group else 'plain'}"))
    gwf.add_job(make_job("before", "label1", script, events_dir))
    flaky = make_job("flaky", "label2", script, events_dir, fail_attempts=1)
    if in_group:
        group = GenericWorkflowGroup("group_order1_A", "order1", blocking=True)
        group.add_job(make_job("group_ok", "label2", script, events_dir))
        group.add_job(flaky)
        gwf.add_job(group, ["before"], None)
        parent = "group_order1_A"
    else:
        gwf.add_job(flaky, ["before"], None)
        parent = "flaky"
    gwf.add_job(make_job("after", "label3", script, events_dir), [parent], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    first = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    assert first.state == WmsStates.FAILED, first.describe()
    assert "after" not in first.events()

    run = restart_and_wait(live_service, first)
    events = run.events()

    assert run.run_id != first.run_id
    assert run.state == WmsStates.SUCCEEDED, run.describe()
    assert events["flaky"].exit_codes == [1, 0]
    # Jobs that succeeded the first time are not rerun.
    assert events["before"].attempts == 1
    if in_group:
        assert events["group_ok"].attempts == 1
    assert events["after"].attempts == 1
    assert events["flaky"].last_end <= events["after"].first_start
    # The final job runs at the end of each DAGMan run.
    assert events["finalJob"].attempts == 2


@pytest.mark.parametrize("blocking", [True, False], ids=["blocking", "nonblocking"])
def test_group_failure(live_service, live_dirs, blocking):
    """What a failure inside a blocking or non-blocking group stops.

    ``group_order1_A`` (one good job, one failing job) is followed by
    ``group_order1_B`` (same label) and by a payload job; ``group_order1_B``
    is followed by another payload job. A blocking group's failure prunes
    the next group; a non-blocking one's doesn't. Payload children of the
    failed group never run either way.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    blocking : `bool`
        Whether the groups are blocking.
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name(f"group_fail_{'b' if blocking else 'nb'}"))
    group_a = GenericWorkflowGroup("group_order1_A", "order1", blocking=blocking)
    group_a.add_job(make_job("a_ok", "label1", script, events_dir))
    group_a.add_job(make_job("a_bad", "label1", script, events_dir, exit_code=3))
    gwf.add_job(group_a)
    group_b = GenericWorkflowGroup("group_order1_B", "order1", blocking=blocking)
    group_b.add_job(make_job("b_job", "label1", script, events_dir))
    gwf.add_job(group_b, ["group_order1_A"], None)
    gwf.add_job(make_job("child_of_a", "label2", script, events_dir), ["group_order1_A"], None)
    gwf.add_job(make_job("child_of_b", "label2", script, events_dir), ["group_order1_B"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.FAILED, run.describe()
    assert events["a_ok"].exit_codes == [0]
    assert events["a_bad"].exit_codes == [3]
    assert "child_of_a" not in events
    assert "finalJob" in events
    if blocking:
        assert "b_job" not in events
        assert "child_of_b" not in events
    else:
        assert events["b_job"].exit_codes == [0]
        assert events["child_of_b"].exit_codes == [0]
        assert events["a_bad"].last_end <= events["b_job"].first_start


# How a job "runs out of memory" in test_memory_scaling, and its holds.
# exit137: the job exits 137, as a wrapper script does when its child is
#     killed; the plugin's on_exit_hold holds it (BPS_EXIT_HOLD_CODE,
#     BPS_EXIT_HOLD_SUBCODE).
# signal: the job SIGKILLs itself (ExitBySignal); on_exit_hold again.
# cgroup: the job really allocates more than it requested and HTCondor's own
#     memory enforcement holds it (HTC_JOB_OUT_OF_RESOURCES, with one of
#     HTC_MEMORY_HOLD_SUBCODES; the subcode depends on the pool's version).
# The codes come from the plugin's constants, so these tests check them
# against what the pool really does.
_EXIT_HOLD = {(BPS_EXIT_HOLD_CODE, BPS_EXIT_HOLD_SUBCODE)}
_HTCONDOR_MEMORY_HOLDS = {(HTC_JOB_OUT_OF_RESOURCES, subcode) for subcode in HTC_MEMORY_HOLD_SUBCODES}
_OOM_CASES = {
    # how: (job kwargs, request_memory, memoryLimit per outcome, holds)
    "exit137": ({"fail_code": 137}, 1024, (4096, 2048), _EXIT_HOLD),
    "signal": ({"fail_code": "kill"}, 1024, (4096, 2048), _EXIT_HOLD),
    "cgroup": ({"alloc_mb": 400}, 128, (2048, 256), _HTCONDOR_MEMORY_HOLDS),
}


@pytest.fixture(scope="module")
def memory_enforcement(live_service, live_session_dir):
    """Check once that the pool holds jobs that exceed their memory.

    Fails (not skips) if it doesn't, with the pool's memory settings, so a
    pool that can't enforce memory can't hide the cgroup tests. Skips if
    the pool has no Linux execute nodes (e.g., a personal pool on macOS):
    HTCondor enforces memory only through Linux cgroups.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_session_dir : `pathlib.Path`
        This session's directory for runs (fixture).

    Returns
    -------
    probe : `MemoryProbe`
        The probe's result.
    """
    systems = execute_node_systems()
    if "LINUX" not in systems:  # pragma: no cover
        pytest.skip(
            "HTCondor enforces memory only on Linux (cgroups); the pool's execute nodes run "
            f"{', '.join(sorted(systems)) or 'nothing'}"
        )
    probe = probe_memory_enforcement(live_session_dir / f"memory_probe_{uuid.uuid4().hex[:8]}")
    print(f"\n{probe.describe()}")
    if not probe.enforced:  # pragma: no cover
        pytest.fail(probe.describe())
    # cover-note: only if the pool enforces memory.
    return probe


def test_pool_enforces_memory_limit(memory_enforcement):
    """HTCondor itself holds a plain job that uses more than request_memory.

    The probe job is submitted directly to the schedd, not through the
    plugin: no DAG and none of the plugin's hold or release rules, so only
    HTCondor's own memory enforcement can hold it. This checks the pool
    (the cgroup cases of test_memory_scaling need enforcement) and that its
    hold codes are ones the plugin's constants know
    (`HTC_MEMORY_HOLD_SUBCODES`).

    Parameters
    ----------
    memory_enforcement : `MemoryProbe`
        Result of probing the pool's memory enforcement (fixture).
    """
    # cover-note: only if the pool enforces memory.
    probe = memory_enforcement
    assert (probe.hold_code, probe.hold_subcode) in _HTCONDOR_MEMORY_HOLDS, probe.describe()


@pytest.mark.parametrize("how", list(_OOM_CASES))
@pytest.mark.parametrize("hits_limit", [False, True], ids=["scales_up", "hits_limit"])
def test_memory_scaling(request, live_service, live_dirs, how, hits_limit):
    """A job held for memory is released with more memory, up to the limit.

    ``periodic_release`` releases the held job with ``request_memory``
    multiplied by 2 each time (at most ``memoryLimit``), as long as the
    attempt that was held asked for less than ``memoryLimit``; a job held
    at ``memoryLimit`` is removed by ``periodic_remove``. The job fails its
    first two attempts (``scales_up``: limit 4x, third attempt succeeds) or
    every attempt (``hits_limit``: limit 2x, removed after the second).

    The schedd evaluates these expressions every PERIODIC_EXPR_INTERVAL (60 s
    by default), so this test takes a few minutes.

    Parameters
    ----------
    request : `pytest.FixtureRequest`
        The requesting test (pytest fixture).
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    how : `str`
        How the job runs out of memory (key of ``_OOM_CASES``).
    hits_limit : `bool`
        Whether the job keeps failing until the memory limit is reached.
    """
    job_kwargs, request_memory, limits, expected_holds = _OOM_CASES[how]
    if how == "cgroup":
        probe = request.getfixturevalue("memory_enforcement")
        # If the pool holds with codes the plugin doesn't release, the job
        # would stay held until the timeout; fail now and say why.
        if (probe.hold_code, probe.hold_subcode) not in expected_holds:  # pragma: no cover
            pytest.fail(
                f"The pool holds memory-exceeded jobs with {probe.hold_code}/{probe.hold_subcode}, "
                f"which the plugin doesn't release (expects {sorted(expected_holds)}).\n"
                f"{probe.describe()}"
            )
    else:
        # Fail on purpose (cgroup jobs fail only while short of memory).
        job_kwargs = job_kwargs | {"fail_attempts": 5 if hits_limit else 2}
    memory_limit = limits[1] if hits_limit else limits[0]

    workdir, events_dir, script = live_dirs
    profile = {"requirements": EXACT_SLOT_REQUIREMENTS}
    if how == "cgroup":
        # A job that HTCondor kills for its memory uses ON_EXIT instead of the
        # plugin's ON_EXIT_OR_EVICT.  With ON_EXIT_OR_EVICT the shadow exits on
        # the hold, while the starter tries to transfer output on the
        # eviction; the hold then comes ~20 s late, and sometimes the starter
        # never finishes and keeps its slot until the startd's
        # MachineMaxVacateTime (600 s by default). On a pool with few slots
        # that starves the other tests (seen on HTCondor 25.0.14). ON_EXIT
        # loses nothing here: on a memory hold the partial output that
        # ON_EXIT_OR_EVICT should save isn't saved either.
        profile["when_to_transfer_output"] = "ON_EXIT"
    gwf = make_workflow(make_run_name(f"memory_{how}"))
    gwf.add_job(
        make_job(
            "hungry",
            "label1",
            script,
            events_dir,
            request_memory=request_memory,
            memory_multiplier=2.0,
            number_of_retries=5,
            profile=profile,
            **job_kwargs,
        )
    )

    config = make_live_config(memoryLimit=memory_limit)
    run = submit_and_wait(live_service, config, gwf, workdir, events_dir, timeout=900)
    hungry = run.events()["hungry"]
    holds = run.holds("hungry")
    details = f"{run.describe()}\nholds: {holds}\nevents: {hungry}"

    expected_attempts = 2 if hits_limit else 3
    assert run.state == (WmsStates.FAILED if hits_limit else WmsStates.SUCCEEDED), details
    assert hungry.attempts == expected_attempts, details
    # Each failed attempt was held, by the rule this case is about.
    assert len(holds) == expected_attempts - 1 + hits_limit, details
    assert set(holds) <= expected_holds, details
    # Every retry got twice the memory, never more than the limit.
    expected_memory = [request_memory * 2**i for i in range(expected_attempts)]
    assert hungry.memory == expected_memory, details
    assert hungry.memory[-1] <= memory_limit


def test_final_job_memory_scaling(live_service, live_dirs):
    """A final job that runs out of memory is retried with more memory.

    The final job gets the same memory rules as the other jobs.  bps runs it
    as a bash script, so running out of memory shows up as an exit code above
    128 (here 137), which the plugin's own hold rule catches; this doesn't
    need a pool that enforces memory.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("final_memory"))
    gwf.add_job(make_job("good", "label1", script, events_dir))
    gwf.add_final(
        make_job(
            "finalJob",
            "finalJob",
            script,
            events_dir,
            fail_attempts=1,
            fail_code=137,
            request_memory=1024,
            memory_multiplier=2.0,
            number_of_retries=5,
            profile={"requirements": EXACT_SLOT_REQUIREMENTS},
        )
    )

    config = make_live_config(memoryLimit=4096)
    run = submit_and_wait(live_service, config, gwf, workdir, events_dir, timeout=900)
    final = run.events()["finalJob"]
    holds = run.holds("finalJob")
    details = f"{run.describe()}\nholds: {holds}\nevents: {final}"

    assert run.state == WmsStates.SUCCEEDED, details
    assert final.exit_codes == [137, 0], details
    assert set(holds) == _EXIT_HOLD and len(holds) == 1, details
    assert final.memory == [1024, 2048], details


_BAD_COMMAND_HOLD_CODE = 6  # HTCondor couldn't start the executable


def _held_job_workflow(name, workdir, events_dir, script, *, bad_command=False, **job_kwargs):
    """Make a workflow whose job "held" gets held, with a child and a final
    job.

    Parameters
    ----------
    name : `str`
        Name for `make_run_name`.
    workdir : `pathlib.Path`
        Work dir of the run.
    events_dir : `pathlib.Path`
        Directory where the jobs record their events.
    script : `pathlib.Path`
        Path to the live job script.
    bad_command : `bool`, optional
        If True, "held" runs a script that doesn't exist, so HTCondor
        holds every attempt (``_BAD_COMMAND_HOLD_CODE``).
    **job_kwargs
        Other `make_job` arguments for "held".

    Returns
    -------
    gwf : `lsst.ctrl.bps.GenericWorkflow`
        The workflow.
    """
    held_script = workdir / "no_such_script.sh" if bad_command else script
    gwf = make_workflow(make_run_name(name))
    gwf.add_job(make_job("held", "label1", held_script, events_dir, **job_kwargs))
    # Not "child": that is a DAGMan keyword and can't be a node name.
    gwf.add_job(make_job("after_held", "label2", script, events_dir), ["held"], None)
    gwf.add_final(make_job("finalJob", "finalJob", script, events_dir))
    return gwf


# case: (job kwargs, hold code of every attempt). Each attempt that can't
# start its executable takes about 20 s before HTCondor holds it, so the
# bad-command case gets only one retry. Without memory_multiplier, nothing
# but a user releaseExpr releases the plugin's exit hold.
_USER_RELEASE_CASES = {
    "badcmd": ({"bad_command": True, "number_of_retries": 1}, _BAD_COMMAND_HOLD_CODE),
    "exit137": ({"fail_code": 137, "fail_attempts": 5, "number_of_retries": 1}, BPS_EXIT_HOLD_CODE),
}


@pytest.mark.parametrize("case", list(_USER_RELEASE_CASES))
def test_user_release_expr(live_service, live_dirs, case):
    """A user ``releaseExpr`` releases the holds it matches.

    The job is held on every attempt, and only the user's expression
    (``HoldReasonCode`` of that hold) releases it, until its retries run
    out.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    case : `str`
        Key of ``_USER_RELEASE_CASES``.
    """
    job_kwargs, hold_code = _USER_RELEASE_CASES[case]
    workdir, events_dir, script = live_dirs
    gwf = _held_job_workflow(f"release_{case}", workdir, events_dir, script, **job_kwargs)
    config = make_live_config(releaseExpr=f"HoldReasonCode =?= {hold_code}")

    run = submit_and_wait(live_service, config, gwf, workdir, events_dir)
    holds = run.holds("held")
    states = {job.name: job.state for job in run.report.jobs or []}

    assert run.state == WmsStates.FAILED, run.describe()
    # Every attempt was held; all but the last were released.
    assert len(holds) == job_kwargs["number_of_retries"] + 1, holds
    assert {code for code, _ in holds} == {hold_code}, holds
    assert states.get("after_held") == WmsStates.PRUNED, run.describe()


# case: (job kwargs, releaseExpr). The bad-command hold has no rule that
# releases it; the exit hold (no memory_multiplier) has only a user
# releaseExpr, here one for another hold.
_UNMATCHED_HOLD_CASES = {
    "badcmd_no_expr": ({"bad_command": True, "number_of_retries": 2}, None),
    "exit137_other_expr": (
        {"fail_code": 137, "fail_attempts": 5, "number_of_retries": 2},
        f"HoldReasonCode =?= {_BAD_COMMAND_HOLD_CODE}",
    ),
}


@pytest.mark.parametrize("case", list(_UNMATCHED_HOLD_CASES))
def test_unmatched_hold_stays_held(live_service, live_dirs, case):
    """A hold that no release rule matches stays held.

    The plugin's own release rules (memory holds, output-transfer holds)
    and the user's ``releaseExpr``, if any, don't match the hold. The test
    waits two ``PERIODIC_EXPR_INTERVAL``, checks the job is still held, and
    then cancels the run.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    case : `str`
        Key of ``_UNMATCHED_HOLD_CASES``.
    """
    job_kwargs, release_expr = _UNMATCHED_HOLD_CASES[case]
    workdir, events_dir, script = live_dirs
    gwf = _held_job_workflow(f"unmatched_{case}", workdir, events_dir, script, **job_kwargs)
    config_values = {} if release_expr is None else {"releaseExpr": release_expr}
    submitted = submit_workflow(live_service, make_live_config(**config_values), gwf, workdir, events_dir)

    # The ads of the run's held node jobs, keyed by job name.
    def held_jobs():
        schedd = htcondor2.Schedd(htcondor2.Collector().locate(htcondor2.DaemonTypes.Schedd))
        ads = schedd.query(
            constraint=f"DAGManJobId == {int(float(submitted.run_id))} && JobStatus == 5",
            projection=["bps_job_name", "HoldReasonCode", "HoldReasonSubCode", "NumJobStarts"],
        )
        return {ad["bps_job_name"]: ad for ad in ads}

    # No rule releases this hold, so the run never ends on its own. Wait
    # for the hold, give the schedd time to release or remove the job if
    # some rule did match, then check it is still held and remove the run.
    # The schedd evaluates periodic_release and periodic_remove every
    # PERIODIC_EXPR_INTERVAL.
    interval = float(htcondor2.param.get("PERIODIC_EXPR_INTERVAL", 60))
    deadline = time.monotonic() + 180
    with cancel_on_error(live_service, submitted):
        while "held" not in (held := held_jobs()):
            assert time.monotonic() < deadline, "the job was never held"
            time.sleep(1)
        first_hold = held["held"]
        # Two intervals: at least one full evaluation after the hold, even if
        # the hold came just after an evaluation.
        time.sleep(2 * interval + 2)
        still_held = held_jobs()
    # Cancel before the asserts, so a failed assert doesn't leave a held DAG
    # on the pool.
    live_service.cancel(submitted.run_id)
    run = wait_for_run(live_service, submitted)

    assert "held" in still_held, f"released or removed although no rule matches {first_hold}"
    # Same NumJobStarts: not released and held again while we slept.
    assert still_held["held"]["NumJobStarts"] == first_hold["NumJobStarts"], (first_hold, still_held)
    assert "after_held" not in run.events()


def test_user_release_expr_at_memory_limit(live_service, live_dirs):
    """A user ``releaseExpr`` also releases a memory hold at the limit.

    The job runs out of memory (exit 137) on every attempt. The plugin's
    memory rule releases it with twice the memory up to ``memoryLimit``;
    the user's ``True`` then keeps releasing it at the limit until its
    retries run out.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    """
    workdir, events_dir, script = live_dirs
    gwf = _held_job_workflow(
        "release_at_limit",
        workdir,
        events_dir,
        script,
        fail_code=137,
        fail_attempts=5,
        number_of_retries=2,
        request_memory=1024,
        memory_multiplier=2.0,
        # The test checks each attempt's slot size.
        profile={"requirements": EXACT_SLOT_REQUIREMENTS},
    )
    config = make_live_config(memoryLimit=2048, releaseExpr="True")

    run = submit_and_wait(live_service, config, gwf, workdir, events_dir)
    held = run.events()["held"]
    holds = run.holds("held")
    states = {job.name: job.state for job in run.report.jobs or []}

    assert run.state == WmsStates.FAILED, run.describe()
    assert states.get("after_held") == WmsStates.PRUNED, run.describe()
    assert set(holds) == _EXIT_HOLD, holds
    # The second attempt already had memoryLimit, where periodic_remove
    # would remove it, but the user's "True" releases it too and the
    # release wins: it reruns at the limit until retries run out.
    # This records current behavior, not an endorsement: a user
    # releaseExpr matching memory holds (e.g., ap_pipe's campaign
    # default "HoldReasonCode >= 6" matches HTCondor's memory holds,
    # whose code is HTC_JOB_OUT_OF_RESOURCES) wastes the remaining
    # retries at the limit. The plugin's own release rule already
    # stops at the limit, but periodic_release ORs the user's
    # releaseExpr in unchanged. If the plugin starts keeping the
    # user's releaseExpr from releasing a memory hold at the limit
    # (so periodic_remove removes the job, as it does without a
    # releaseExpr), change these two assertions (then: 2 holds,
    # memory [1024, 2048]).
    assert len(holds) == 3, holds
    assert held.memory == [1024, 2048, 2048], held


@pytest.mark.parametrize(
    ("retry_unless_exit", "exit_code", "stops"),
    [(2, 2, True), ([2, 5], 5, True), ([2, 5], 3, False)],
    ids=["int_match", "list_match", "list_no_match"],
)
def test_retry_unless_exit(live_service, live_dirs, retry_unless_exit, exit_code, stops):
    """Retries stop at the exit codes set to stop them, and only those.

    Parameters
    ----------
    live_service : `lsst.ctrl.bps.htcondor.HTCondorService`
        Service for the reachable pool (fixture).
    live_dirs : `tuple` [`pathlib.Path`, `pathlib.Path`, `pathlib.Path`]
        Work dir, events dir and job script (fixture).
    retry_unless_exit : `int` or `list` [`int`]
        Exit codes that stop retries.
    exit_code : `int`
        Exit code of every attempt.
    stops : `bool`
        Whether ``exit_code`` is one of ``retry_unless_exit``, so the
        first attempt is the only one.
    """
    number_of_retries = 2
    workdir, events_dir, script = live_dirs
    gwf = make_workflow(make_run_name("retry_unless"))
    gwf.add_job(
        make_job(
            "job",
            "label1",
            script,
            events_dir,
            exit_code=exit_code,
            number_of_retries=number_of_retries,
            retry_unless_exit=retry_unless_exit,
        )
    )

    run = submit_and_wait(live_service, make_live_config(), gwf, workdir, events_dir)
    events = run.events()

    assert run.state == WmsStates.FAILED, run.describe()
    expected_attempts = 1 if stops else number_of_retries + 1
    assert events["job"].exit_codes == [exit_code] * expected_attempts
