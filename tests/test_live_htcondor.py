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

import re
import uuid
from pathlib import Path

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
    LIVE_ENV_VAR,
    LIVE_SESSION_KEY,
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
    restart_and_wait,
    submit_and_wait,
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
# The schedd reuses claims: a retry may land in a bigger dynamic slot left
# by an earlier job of the same user (e.g. another test), and the cgroup
# limit is the slot's size, not request_memory. Only take dynamic slots
# no bigger than the request (requests here are multiples of 128 MB, so
# HTCondor's rounding doesn't matter).
_EXACT_SLOT = "TARGET.DynamicSlot =!= true || TARGET.Memory <= MY.RequestMemory"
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
            profile={"requirements": _EXACT_SLOT},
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
