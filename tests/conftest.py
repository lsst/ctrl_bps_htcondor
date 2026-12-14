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

"""Pytest hooks for the live HTCondor tests (``test_live_htcondor.py``).

They only do something when the live tests are turned on. Each pytest
session that runs live tests puts its runs in a new session directory under
`~.htc_live_utils.live_base_dir`; at the end of the session, only the newest
sessions are kept (see `~.htc_live_utils.prune_live_sessions`). With
pytest-xdist the controller picks the name and passes it to its workers, and
only the controller prunes, after all workers are done. Under xdist's
default ``load`` scheduling (as scons uses), the live tests use work stealing
instead, so they run in parallel.
"""

__all__: list[str] = []

import collections
from pathlib import Path

import pytest

from .htc_live_utils import (
    LIVE_SESSION_KEY,
    live_base_dir,
    live_keep_sessions,
    live_tests_enabled,
    make_session_name,
    prune_live_sessions,
)

_WORKER_INPUT_KEY = "ctrl_bps_htcondor_live_session"
_LIVE_TEST_FILE = "test_live_htcondor.py"


def pytest_configure(config: pytest.Config) -> None:
    """Pick this session's directory name and check the settings.

    Parameters
    ----------
    config : `pytest.Config`
        The pytest config.
    """
    if not live_tests_enabled():
        return
    workerinput = getattr(config, "workerinput", None)
    if workerinput is not None:  # pytest-xdist worker: use the controller's name
        config.stash[LIVE_SESSION_KEY] = workerinput[_WORKER_INPUT_KEY]
        return
    try:
        live_base_dir()
        live_keep_sessions()
    except ValueError as exc:
        raise pytest.UsageError(str(exc)) from None
    config.stash[LIVE_SESSION_KEY] = make_session_name()


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node) -> None:
    """Pass the session directory name to a pytest-xdist worker.

    Parameters
    ----------
    node : `xdist.workermanage.WorkerController`
        The worker being started.
    """
    if LIVE_SESSION_KEY in node.config.stash:
        node.workerinput[_WORKER_INPUT_KEY] = node.config.stash[LIVE_SESSION_KEY]


# optionalhook: the hook comes from pytest-xdist; without xdist installed,
# pytest would otherwise reject it as unknown.
@pytest.hookimpl(optionalhook=True)
def pytest_xdist_make_scheduler(config: pytest.Config, log):
    """Use work stealing instead of ``load`` when the live tests run.

    ``load`` hands out the remaining tests in chunks in collection order, so
    when all tests run (e.g., under scons, which passes ``-d``) one worker
    gets most of the slow live tests in ``test_live_htcondor.py`` and they
    run one after another. Work stealing lets idle workers take them. Other
    ``--dist`` modes and runs without the live tests are left alone.

    Parameters
    ----------
    config : `pytest.Config`
        The pytest config.
    log : `execnet.Producer`
        Logger for the scheduler.

    Returns
    -------
    scheduler : `xdist.scheduler.WorkStealingScheduling` or `None`
        The scheduler to use, or `None` to let xdist choose.
    """
    if live_tests_enabled() and config.getoption("dist") == "load":
        # Only xdist calls this hook, so it's installed; importing here keeps
        # plain pytest runs working without it.
        from xdist.scheduler import WorkStealingScheduling

        return WorkStealingScheduling(config, log)
    return None


# pytest-cov stops measuring before pytest calls pytest_sessionfinish and
# pytest_terminal_summary, so these hooks and their helpers are left out of
# coverage. They run at the end of every live session: its summary shows
# the session directory, and pruning is tested in test_htc_live_utils.py.
def _session_dir(config: pytest.Config) -> Path | None:  # pragma: no cover
    """Return this session's directory if live tests used it, else `None`.

    Parameters
    ----------
    config : `pytest.Config`
        The pytest config.

    Returns
    -------
    session_dir : `pathlib.Path` or `None`
        The directory, or `None` in a worker or if no live test ran.
    """
    if hasattr(config, "workerinput") or LIVE_SESSION_KEY not in config.stash:
        return None
    session_dir = live_base_dir() / config.stash[LIVE_SESSION_KEY]
    if not session_dir.is_dir():
        return None
    if not any(session_dir.iterdir()):
        # Every live test skipped before making a run. Don't keep an empty
        # session: it would count towards the kept sessions and push out
        # older ones that have runs.
        session_dir.rmdir()
        return None
    return session_dir


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:  # pragma: no cover
    """Remove older session directories once a live session is done.

    Parameters
    ----------
    session : `pytest.Session`
        The finished session.
    exitstatus : `int`
        The session's exit status.
    """
    session_dir = _session_dir(session.config)
    if session_dir is not None:
        prune_live_sessions(session_dir.parent, live_keep_sessions(), session_dir.name)


def _live_skip_reasons(terminalreporter) -> collections.Counter[str]:  # pragma: no cover
    """Count why live tests were skipped in this session.

    Parameters
    ----------
    terminalreporter : `_pytest.terminal.TerminalReporter`
        The reporter holding the session's test reports.

    Returns
    -------
    reasons : `collections.Counter` [`str`]
        Number of skipped live tests per skip reason.
    """
    reasons: collections.Counter[str] = collections.Counter()
    for report in terminalreporter.stats.get("skipped", []):
        if _LIVE_TEST_FILE not in getattr(report, "nodeid", ""):
            continue
        longrepr = report.longrepr
        reason = longrepr[2] if isinstance(longrepr, tuple) and len(longrepr) == 3 else str(longrepr)
        reasons[reason.removeprefix("Skipped: ")] += 1
    return reasons


# trylast: print after the other summaries (e.g., coverage, durations), just
# above pytest's final counts, where people look.
@pytest.hookimpl(trylast=True)
def pytest_terminal_summary(  # pragma: no cover
    terminalreporter, exitstatus: int, config: pytest.Config
) -> None:
    """Say where this session's live runs are, or why live tests skipped.

    Runs without ``-rs`` (e.g., under scons) only show a count of skipped
    tests, so a run that asked for the live tests but skipped them says why.

    Parameters
    ----------
    terminalreporter : `_pytest.terminal.TerminalReporter`
        Writes to the terminal.
    exitstatus : `int`
        The session's exit status.
    config : `pytest.Config`
        The pytest config.
    """
    if not live_tests_enabled():
        return
    lines = [
        f"Live HTCondor tests requested but {count} skipped: {reason}"
        for reason, count in sorted(_live_skip_reasons(terminalreporter).items())
    ]
    session_dir = _session_dir(config)
    if session_dir is not None:
        lines.append(f"Live HTCondor test runs: {session_dir}")
    if lines:
        terminalreporter.write_sep("=", "live HTCondor tests")
        for line in lines:
            terminalreporter.write_line(line)
