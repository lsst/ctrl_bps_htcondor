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
# respectively.  If you choose the GPL option then the following text applies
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
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""Module enabling collecting telemetry data from the payload jobs."""

from __future__ import annotations

__all__ = ["TelemetryConfigurator"]

import logging
import os
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from lsst.ctrl.bps import BpsConfig

    from .lssthtc import HTCDag, HTCJob


_LOG = logging.getLogger(__name__)

# Location of the DAGMan POST script ingesting the payload logs.
POST_SCRIPT = Path(__file__).parent / "telemetry_post.sh"

# Name of the file with the settings for the POST script.
SETTINGS = "telemetry_settings.sh"

# Environment variable with the payload log set by the POST script for the
# log collector.
LOG_ENV_VAR = "BPS_TLM_LOG"


class TelemetryConfigurator:
    """Class responsible for configuring collection of telemetry data.

    The payload jobs are expected to write their logs, in JSON format, to
    a file (``telemetryLogFile``) in their working directory. The file is
    transferred back to the job's directory on the access point when the job
    ends. Then a DAGMan POST script runs a log collector
    (``telemetryCommand``) on the access point which sends the records from
    the file to their destination(s).

    The plugin does not depend on any particular log collector (e.g. Fluent
    Bit). It runs the command from the submit directory, passing the path to
    the payload log in the ``BPS_TLM_LOG`` environment variable. The command
    is responsible for pointing the collector to its configuration. If
    ``telemetryConfigFile`` is set, the plugin writes the collector's
    configuration (``telemetryConfig``) to a file with that name in the
    submit directory, so the command can refer to it as
    ``{telemetryConfigFile}``. Otherwise, no configuration file is written
    and ``telemetryConfig`` is ignored, e.g., when the collector is
    configured on the command line.

    Parameters
    ----------
    config : `lsst.ctrl.bps.BpsConfig`
        BPS configuration.
    search_opts : `dict` [`str`, `~typing.Any`], optional
        Options to use while searching the BPS configuration for values.

    Raises
    ------
    KeyError
        Raised if the BPS configuration has no ``telemetry`` section.
    ValueError
        Raised if a required setting is missing or a setting has an invalid
        value.

    Notes
    -----
    BPS variables (``{var}``) in the settings are replaced when the
    workflow is submitted. BPS variables that cannot be resolved are replaced
    by empty strings. Environment variables (``${VAR}``) are left intact,
    e.g., for the log collector to expand when it runs, i.e., in the
    environment of DAGMan on the access point.
    """

    def __init__(self, config: BpsConfig, search_opts: dict[str, Any] | None = None) -> None:
        settings = config.get(".telemetry", None)
        if not settings:
            raise KeyError("telemetry section not found")
        opts: dict[str, Any] = dict(search_opts) if search_opts else {}
        opts |= {"searchobj": settings, "replaceVars": True, "expandEnvVars": False}

        # All telemetry settings are looked up the same way and needed
        # as strings, so this helper keeps that logic in one place instead
        # of repeating it for every setting. It is local, as nothing else
        # needs it.
        def get(key: str, strip: bool = True) -> str:
            _, value = config.search(key, opts)
            value = str(value) if value is not None else ""
            return value.strip() if strip else value

        self.config_file = get("telemetryConfigFile")
        if self.config_file:
            self.config = get("telemetryConfig", strip=False)
            if not self.config.strip():
                raise ValueError("'telemetryConfig' must be set if 'telemetryConfigFile' is set")
        else:
            self.config = ""
            if "telemetryConfig" in settings:
                _LOG.warning("'telemetryConfigFile' is not set, ignoring 'telemetryConfig'")

        self.command = shlex.split(get("telemetryCommand"))
        if not self.command:
            raise ValueError("'telemetryCommand' must be set to collect telemetry data")

        self.check_command = shlex.split(get("telemetryCheckCommand"))

        self.log_file = get("telemetryLogFile")
        for key, value, required in (
            ("telemetryConfigFile", self.config_file, False),
            ("telemetryLogFile", self.log_file, True),
        ):
            if not value and not required:
                continue
            if not value or Path(value).name != value or value in (".", ".."):
                raise ValueError(f"'{key}' must be a file name, got '{value}'")
        names = [name for name in (self.config_file, self.log_file, SETTINGS) if name]
        if len(set(names)) != len(names):
            raise ValueError(
                f"'telemetryConfigFile' ({self.config_file}) and 'telemetryLogFile' ({self.log_file}) "
                f"must be different from each other and from '{SETTINGS}'"
            )

        timeout = get("telemetryTimeout")
        try:
            self.timeout = int(timeout)
        except ValueError:
            raise ValueError(f"'telemetryTimeout' must be an integer, got '{timeout}'") from None
        if self.timeout <= 0:
            raise ValueError(f"'telemetryTimeout' must be positive, got '{self.timeout}'")

        self.is_prepared = False

    def prepare(self, prefix: Path | str | None = None) -> None:
        """Write the files needed to collect telemetry data.

        Parameters
        ----------
        prefix : `pathlib.Path` | `str`, optional
            Submit directory. If not provided, the files will be written
            relative to the current directory.

        Raises
        ------
        OSError
            Raised if any of the files cannot be created.

        Notes
        -----
        The following files are written to the submit directory:

        - the log collector configuration (``telemetryConfigFile``), only if
          ``telemetryConfigFile`` is set,
        - the settings for the POST script (``telemetry_settings.sh``),
        - an empty placeholder for the payload log (see `configure`).

        The settings for the POST script (``telemetryCommand``,
        ``telemetryLogFile``, and ``telemetryTimeout``) are written to a file
        the script sources instead of being passed to it as arguments
        because:

        - the command may consist of multiple words, some possibly quoted.
          A Bash array preserves them without dealing with the escaping
          rules of DAGMan's ``SCRIPT`` command,
        - the settings are the same for every job, so passing them as
          arguments would repeat them on every node's POST script line,
          inflating the DAG files (including the subdag ones),
        - they can be changed in a single place, e.g., before restarting
          a workflow.

        The empty placeholder (``telemetryLogFile``) is transferred to the
        execution point with every HTCondor job, so the file listed in the
        job's output files always exists when the job exits. Otherwise,
        HTCondor would put the job on hold if the payload job did not write
        its log, e.g., because the user did not configure it to or it failed
        before it started logging. If that happens, the empty file is
        transferred back and the POST script finds nothing to send. Every
        attempt of a retried job also starts with an empty file, so the log
        of a previous attempt is not sent again. The placeholder also gives
        ``telemetryCheckCommand`` an existing (empty) log file to point to
        when the workflow is submitted (see `validate`).
        """
        submit_dir = Path(prefix) if prefix else Path()
        settings = (
            f"telemetry_command=({shlex.join(self.command)})\n"
            f"telemetry_log_file={shlex.quote(self.log_file)}\n"
            f"telemetry_timeout={self.timeout}\n"
        )
        files = {SETTINGS: settings, self.log_file: ""}
        if self.config_file:
            files[self.config_file] = self.config
        try:
            submit_dir.mkdir(parents=True, exist_ok=True)
            for name, content in files.items():
                (submit_dir / name).write_text(content)
        except OSError as exc:
            _LOG.error("Could not write telemetry files to '%s': %s", submit_dir, exc.strerror)
            raise

        self.is_prepared = True

    def check(self) -> None:
        """Check if the telemetry commands are available on the access point.

        Raises
        ------
        FileNotFoundError
            Raised if a command cannot be found.
        """
        for cmd in (self.command, self.check_command):
            if cmd and shutil.which(cmd[0]) is None:
                raise FileNotFoundError(f"telemetry command '{cmd[0]}' not found")

    def validate(self, prefix: Path | str | None = None) -> None:
        """Validate the log collector configuration with the check command.

        Parameters
        ----------
        prefix : `pathlib.Path` | `str`, optional
            Submit directory. If not provided, the current directory is used.

        Raises
        ------
        RuntimeError
            Raised if the prepare step was omitted.
        ValueError
            Raised if the check command fails.

        Notes
        -----
        The check command (``telemetryCheckCommand``) is optional. If set,
        it runs from the submit directory in the same environment as
        the log collector run by the POST script, with ``BPS_TLM_LOG``
        pointing to the empty placeholder of the payload log.
        """
        if not self.is_prepared:
            raise RuntimeError(
                "cannot validate the telemetry configuration "
                f"(hint: run {type(self).__qualname__}.prepare() first)"
            )
        if not self.check_command:
            return
        submit_dir = (Path(prefix) if prefix else Path()).absolute()
        env = os.environ | {LOG_ENV_VAR: str(submit_dir / self.log_file)}
        result = subprocess.run(
            self.check_command,
            cwd=submit_dir,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            output = f"{result.stdout}{result.stderr}".strip()
            raise ValueError(
                f"telemetry check command '{shlex.join(self.check_command)}' failed "
                f"(exit code: {result.returncode}):\n{output}"
            )

    def configure(self, dag: HTCDag) -> None:
        """Make payload jobs bring back their logs and ingest them.

        Parameters
        ----------
        dag : `lsst.ctrl.bps.htcondor.HTCDag`
            HTCondor DAG.

        Raises
        ------
        RuntimeError
            Raised if the prepare step was omitted.

        Notes
        -----
        For every payload job, including the jobs in subdags and the final
        job:

        - the payload log is added to the job's output files and renamed to
          ``<job name>.<log file>`` in the job's directory,
        - an empty placeholder of the payload log is added to the job's input
          files so the output transfer does not fail (and HTCondor does not
          put the job on hold) if the payload never writes it,
        - a POST script ingesting the payload log is added to the job's node.
          If the node already had a POST script, it is run by the new one
          afterwards and decides the outcome of the node.

        NOOP jobs, jobs using package-provided submit files (e.g. group status
        checks), and service jobs are left unchanged.

        All paths are relative to the job's directory (i.e., its initial
        working directory set by DAGMan via ``DIR``) to keep the submit
        directory relocatable.
        """
        if not self.is_prepared:
            raise RuntimeError(
                "cannot configure collecting telemetry data "
                f"(hint: run {type(self).__qualname__}.prepare() first)"
            )

        # Jobs in subdags have DIR set relative to the subdag directory, but
        # it resolves to the same location (submit_path / job.subdir) as for
        # the jobs in the top-level DAG.
        cache: dict[str, str] = {}
        self._configure_dag(dag, cache)

    def _configure_dag(self, dag: HTCDag, cache: dict[str, str]) -> None:
        """Walk the DAG recursively and update the payload jobs.

        Parameters
        ----------
        dag : `lsst.ctrl.bps.htcondor.HTCDag`
            HTCondor DAG.
        cache : `dict` [`str`, `str`]
            Mapping between job directories and the path of the submit
            directory relative to them.
        """
        for _, job in dag.nodes(data="data"):
            if job.subdag is not None:
                self._configure_dag(job.subdag, cache)
            else:
                self._configure_job(job, cache)
        final_job = dag.graph.get("final_job")
        if final_job is not None:
            self._configure_job(final_job, cache)

    def _configure_job(self, job: HTCJob, cache: dict[str, str]) -> None:
        """Make the job bring back its payload log and ingest it.

        Parameters
        ----------
        job : `lsst.ctrl.bps.htcondor.HTCJob`
            HTCondor job.
        cache : `dict` [`str`, `str`]
            Mapping between job directories and the path of the submit
            directory relative to them.
        """
        # Skip jobs that run no payload: jobs without a job directory (e.g.
        # service jobs, group status checks) and NOOP jobs.
        if job.subdir is None or job.dagcmds.get("noop", False):
            return

        # Skip a job that is already configured. Otherwise, a repeated call
        # would chain the POST script to itself and send the log twice.
        post = job.dagcmds.get("post")
        if post and post.get("executable") == str(POST_SCRIPT):
            return

        subdir = str(job.subdir)
        try:
            submit_dir = cache[subdir]
        except KeyError:
            submit_dir = cache[subdir] = str(Path().relative_to(subdir, walk_up=True))
        # The POST script builds the same name from the job name it gets
        # and telemetryLogFile from the settings.
        log_file = f"{job.name}.{self.log_file}"

        _append(job.cmds, "transfer_input_files", f"{submit_dir}/{self.log_file}", ",")
        _append(job.cmds, "transfer_output_files", self.log_file, ",")
        _append(job.cmds, "transfer_output_remaps", f"{self.log_file}={log_file}", ";", quoted=True)

        # A node can have only one POST script, so the new one will run
        # the existing one after ingesting the log.
        args = f"{submit_dir} {job.name} $RETURN"
        new_post = {"executable": str(POST_SCRIPT), "arguments": args}
        if post:
            new_post = dict(post) | new_post
            new_post["arguments"] = f"{args} -- {post['executable']} {post.get('arguments', '')}".rstrip()
        job.dagcmds["post"] = new_post


def _append(cmds: dict[str, str], key: str, item: str, sep: str, quoted: bool = False) -> None:
    """Append an item to a list-like HTCondor submit command.

    Parameters
    ----------
    cmds : `dict` [`str`, `str`]
        HTCondor submit commands.
    key : `str`
        Name of the command.
    item : `str`
        Item to append (if not already present).
    sep : `str`
        Separator between the items.
    quoted : `bool`, optional
        Whether the value of the command is enclosed in double quotes.
    """
    value = cmds.get(key, "")
    if value == '""':
        value = ""
    if quoted:
        value = value.strip('"')
    items = [i for i in value.split(sep) if i]
    if item not in items:
        items.append(item)
    value = sep.join(items)
    cmds[key] = f'"{value}"' if quoted else value
