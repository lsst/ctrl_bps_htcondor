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

"""Unit tests for TelemetryConfigurator class and the POST script."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

from lsst.ctrl.bps import BpsConfig
from lsst.ctrl.bps.htcondor import HTCDag, HTCJob
from lsst.ctrl.bps.htcondor.htcondor_config import HTC_DEFAULTS_URI
from lsst.ctrl.bps.htcondor.telemetry_configurator import POST_SCRIPT, TelemetryConfigurator

TELEMETRY_CONFIG = """\
pipeline:
  inputs:
    - name: tail
      path: ${BPS_TLM_LOG}
      run: "{uniqProcName}"
      tag: "{notAVar}"
  outputs:
    - name: loki
      http_passwd: ${LOKI_PASSWORD}
      tenant_id: {operator}
"""

EXPECTED_CONFIG = """\
pipeline:
  inputs:
    - name: tail
      path: ${BPS_TLM_LOG}
      run: "u_jdoe_run"
      tag: ""
  outputs:
    - name: loki
      http_passwd: ${LOKI_PASSWORD}
      tenant_id: jdoe
"""


def _make_job(name: str, subdir: str | None = None, **dagcmds) -> HTCJob:
    job = HTCJob(name)
    if subdir is not None:
        job.subdir = Path(subdir)
        job.add_dag_cmds({"dir": subdir})
    job.add_dag_cmds(dagcmds)
    return job


def _post_args(submit_dir: str, name: str) -> str:
    return f"{submit_dir} {name} $RETURN"


class TelemetryConfiguratorTestCase(unittest.TestCase):
    """Unit tests for TelemetryConfigurator class."""

    def setUp(self):
        self.config = BpsConfig(
            {
                "operator": "jdoe",
                "uniqProcName": "u_jdoe_run",
                "payloadName": "{undefinedVar}",
                "telemetryLogFile": "payload-log.json",
                "telemetryTimeout": 300,
                "telemetryConfigFile": "collector.yaml",
                "telemetryCheckCommand": "",
                "telemetry": {
                    "telemetryCommand": "/opt/fluent-bit/bin/fluent-bit --quiet -c {telemetryConfigFile}",
                    "telemetryConfig": TELEMETRY_CONFIG,
                },
            }
        )
        self.tmpdir = tempfile.TemporaryDirectory()
        self.prefix = Path(self.tmpdir.name)

    def tearDown(self):
        self.tmpdir.cleanup()

    def testInit(self):
        """Test reading the settings."""
        configurator = TelemetryConfigurator(self.config)
        self.assertEqual(configurator.config, EXPECTED_CONFIG)
        self.assertEqual(
            configurator.command, ["/opt/fluent-bit/bin/fluent-bit", "--quiet", "-c", "collector.yaml"]
        )
        self.assertEqual(configurator.check_command, [])
        self.assertEqual(configurator.config_file, "collector.yaml")
        self.assertEqual(configurator.log_file, "payload-log.json")
        self.assertEqual(configurator.timeout, 300)
        self.assertFalse(configurator.is_prepared)

    def testInitOverrides(self):
        """Test that settings in the telemetry section take precedence."""
        self.config[".telemetry.telemetryLogFile"] = "log.json"
        self.config[".telemetry.telemetryTimeout"] = "10"
        self.config[".telemetry.telemetryConfigFile"] = "vector.toml"
        self.config[".telemetry.telemetryCheckCommand"] = "vector validate {telemetryConfigFile}"
        configurator = TelemetryConfigurator(self.config)
        self.assertEqual(configurator.log_file, "log.json")
        self.assertEqual(configurator.timeout, 10)
        self.assertEqual(configurator.config_file, "vector.toml")
        self.assertEqual(configurator.command[-1], "vector.toml")
        self.assertEqual(configurator.check_command, ["vector", "validate", "vector.toml"])

    def testInitNoTelemetry(self):
        """Test that KeyError is raised if there is no telemetry section."""
        del self.config[".telemetry"]
        with self.assertRaises(KeyError):
            TelemetryConfigurator(self.config)

    def testInitMissingRequired(self):
        """Test that ValueError is raised if a required setting is missing."""
        for key in ("telemetryConfig", "telemetryCommand"):
            for value in (None, " "):
                with self.subTest(key=key, value=value):
                    config = BpsConfig(self.config)
                    if value is None:
                        del config[f".telemetry.{key}"]
                    else:
                        config[f".telemetry.{key}"] = value
                    with self.assertRaisesRegex(ValueError, key):
                        TelemetryConfigurator(config)

    def testInitBadSettings(self):
        """Test that ValueError is raised for invalid values."""
        for key, value in (
            ("telemetryLogFile", ""),
            ("telemetryLogFile", "logs/payload-log.json"),
            ("telemetryLogFile", "/abs/payload-log.json"),
            ("telemetryConfigFile", "conf/collector.yaml"),
            ("telemetryConfigFile", ".."),
            ("telemetryConfigFile", "payload-log.json"),
            ("telemetryConfigFile", "telemetry_settings.sh"),
            ("telemetryTimeout", "soon"),
            ("telemetryTimeout", 0),
        ):
            with self.subTest(key=key, value=value):
                config = BpsConfig(self.config)
                config[f".{key}"] = value
                with self.assertRaisesRegex(ValueError, key):
                    TelemetryConfigurator(config)

    def testPrepare(self):
        """Test writing the files."""
        configurator = TelemetryConfigurator(self.config)
        configurator.prepare(prefix=self.prefix)
        self.assertTrue(configurator.is_prepared)

        self.assertEqual(
            sorted(p.name for p in self.prefix.iterdir()),
            ["collector.yaml", "payload-log.json", "telemetry_settings.sh"],
        )
        self.assertEqual((self.prefix / "collector.yaml").read_text(), EXPECTED_CONFIG)
        self.assertEqual((self.prefix / "payload-log.json").read_text(), "")
        self.assertEqual(
            (self.prefix / "telemetry_settings.sh").read_text(),
            "telemetry_command=(/opt/fluent-bit/bin/fluent-bit --quiet -c collector.yaml)\n"
            "telemetry_log_file=payload-log.json\n"
            "telemetry_timeout=300\n",
        )

    def testNoConfigFile(self):
        """Test that no configuration file is written if not requested."""
        del self.config[".telemetryConfigFile"]
        self.config[".telemetry.telemetryCommand"] = "/opt/fluent-bit/bin/fluent-bit -c /etc/fb.yaml"
        with self.assertLogs("lsst.ctrl.bps.htcondor.telemetry_configurator", "WARNING") as cm:
            configurator = TelemetryConfigurator(self.config)
        self.assertIn("ignoring 'telemetryConfig'", cm.output[0])
        self.assertEqual(configurator.config_file, "")
        self.assertEqual(configurator.config, "")

        # Without telemetryConfig, there is nothing to warn about.
        del self.config[".telemetry.telemetryConfig"]
        with self.assertNoLogs("lsst.ctrl.bps.htcondor.telemetry_configurator", "WARNING"):
            configurator = TelemetryConfigurator(self.config)

        configurator.prepare(prefix=self.prefix)
        self.assertEqual(
            sorted(p.name for p in self.prefix.iterdir()), ["payload-log.json", "telemetry_settings.sh"]
        )

    def testDefaultConfig(self):
        """Test the default configuration of the log collector."""
        # Not using update() as BpsConfig.__getitem__ replaces the variables.
        config = BpsConfig(HTC_DEFAULTS_URI)
        config[".telemetry"] = {"telemetryCommand": "/opt/fluent-bit/bin/fluent-bit --quiet -c /etc/fb.yaml"}
        configurator = TelemetryConfigurator(config)
        # By default, no configuration file is written.
        self.assertEqual(configurator.config_file, "")
        self.assertEqual(configurator.config, "")

        config[".telemetry.telemetryCommand"] = (
            "/opt/fluent-bit/bin/fluent-bit --quiet -c {telemetryConfigFile}"
        )
        config[".telemetry.telemetryConfigFile"] = "fluent-bit.yaml"
        configurator = TelemetryConfigurator(config)
        self.assertEqual(configurator.config_file, "fluent-bit.yaml")
        # The check is a dry run of the command running Fluent Bit.
        self.assertEqual(
            configurator.check_command,
            ["/opt/fluent-bit/bin/fluent-bit", "--quiet", "-c", "fluent-bit.yaml", "--dry-run"],
        )

        # It sends the records, as JSON objects, to the local Loki instance.
        main = yaml.safe_load(configurator.config)
        (output,) = main["pipeline"]["outputs"]
        self.assertEqual(output["name"], "loki")
        self.assertEqual(output["match"], "*")
        self.assertEqual((output["host"], output["port"]), ("localhost", 3100))
        self.assertEqual(output["labels"], "job=bps")
        self.assertEqual(output["line_format"], "json")
        (tail,) = main["pipeline"]["inputs"]
        self.assertEqual(tail["name"], "tail")
        self.assertEqual(tail["path"], "${BPS_TLM_LOG}")
        self.assertTrue(tail["read_from_head"])
        self.assertTrue(tail["exit_on_eof"])
        (parser,) = main["parsers"]
        self.assertEqual(parser["name"], tail["parser"])
        self.assertEqual(parser["format"], "json")
        self.assertTrue(parser["time_keep"])
        # The records are sent as they are.
        self.assertNotIn("processors", tail)
        self.assertNotIn("filters", main["pipeline"])

    def testPrepareFailure(self):
        """Test that the error is raised if the files cannot be written."""
        configurator = TelemetryConfigurator(self.config)
        os.chmod(self.prefix, 0o500)
        try:
            with self.assertRaises(OSError):
                configurator.prepare(prefix=self.prefix / "sub")
        finally:
            os.chmod(self.prefix, 0o700)
        self.assertFalse(configurator.is_prepared)

    def testCheck(self):
        """Test checking if the telemetry commands are available."""
        configurator = TelemetryConfigurator(self.config)
        with mock.patch("shutil.which", return_value="/opt/fluent-bit/bin/fluent-bit") as which:
            configurator.check()
        which.assert_called_once_with("/opt/fluent-bit/bin/fluent-bit")
        with mock.patch("shutil.which", return_value=None):
            with self.assertRaises(FileNotFoundError):
                configurator.check()

        self.config[".telemetryCheckCommand"] = "/opt/checker"
        configurator = TelemetryConfigurator(self.config)
        with mock.patch("shutil.which", side_effect=lambda cmd: None if cmd == "/opt/checker" else cmd):
            with self.assertRaisesRegex(FileNotFoundError, "/opt/checker"):
                configurator.check()

    def testValidate(self):
        """Test validating the configuration with the check command."""
        configurator = TelemetryConfigurator(self.config)
        with self.assertRaises(RuntimeError):
            configurator.validate(prefix=self.prefix)
        configurator.prepare(prefix=self.prefix)

        # Without the check command, nothing is run.
        with mock.patch("subprocess.run") as run:
            configurator.validate(prefix=self.prefix)
        run.assert_not_called()

        self.config[".telemetryCheckCommand"] = (
            "/opt/fluent-bit/bin/fluent-bit --dry-run -c {telemetryConfigFile}"
        )
        configurator = TelemetryConfigurator(self.config)
        configurator.prepare(prefix=self.prefix)
        ok = subprocess.CompletedProcess([], 0, stdout="", stderr="")
        with mock.patch("subprocess.run", return_value=ok) as run:
            configurator.validate(prefix=self.prefix)
        args, kwargs = run.call_args
        self.assertEqual(args[0], ["/opt/fluent-bit/bin/fluent-bit", "--dry-run", "-c", "collector.yaml"])
        self.assertEqual(kwargs["cwd"], self.prefix.absolute())
        self.assertEqual(kwargs["env"]["BPS_TLM_LOG"], str(self.prefix.absolute() / "payload-log.json"))

        bad = subprocess.CompletedProcess([], 1, stdout="banner\n", stderr="[error] bad output\n")
        with mock.patch("subprocess.run", return_value=bad):
            with self.assertRaisesRegex(ValueError, r"exit code: 1\):\nbanner\n\[error\] bad output"):
                configurator.validate(prefix=self.prefix)

    def testValidateRun(self):
        """Test that the check command runs from the submit directory."""
        self.config[".telemetryCheckCommand"] = "sh -c 'test -f {telemetryConfigFile} -a -f \"$BPS_TLM_LOG\"'"
        configurator = TelemetryConfigurator(self.config)
        configurator.prepare(prefix=self.prefix)
        configurator.validate(prefix=self.prefix)
        (self.prefix / "collector.yaml").unlink()
        with self.assertRaisesRegex(ValueError, "exit code: 1"):
            configurator.validate(prefix=self.prefix)

    def testConfigureWithoutPrepare(self):
        """Test that the configure step requires the prepare step."""
        configurator = TelemetryConfigurator(self.config)
        with self.assertRaises(RuntimeError):
            configurator.configure(HTCDag(name="dag"))

    def testConfigure(self):
        """Test configuring the payload jobs only."""
        dag = HTCDag(name="dag")

        job1 = _make_job("job1", "jobs/label1/1")
        job1.add_job_cmds({"transfer_output_files": '""'})
        dag.add_job(job1)
        job2 = _make_job("job2", "jobs/label2")
        job2.add_job_cmds(
            {
                "transfer_input_files": "/abs/input.txt",
                "transfer_output_files": "out.txt",
                "transfer_output_remaps": '"out.txt=/abs/out.txt"',
            }
        )
        dag.add_job(job2)
        noop = _make_job("noop", noop=True)
        dag.add_job(noop)
        check = _make_job("check", dir="subdags/wms_group")
        dag.add_job(check)

        subdag = HTCDag(name="group")
        job3 = _make_job("job3", "jobs/label3/a/b")
        subdag.add_job(job3)
        group_post = {"defer": "", "executable": "/pkg/subdag_post.sh", "arguments": "wms_group $RETURN"}
        group = _make_job("wms_group", dir="subdags/wms_group", post=group_post)
        group.subdag = subdag
        dag.add_job(group)

        final_post = {
            "defer": "",
            "executable": "/pkg/final_post.sh",
            "arguments": "final $DAG_STATUS $RETURN",
        }
        final = _make_job("final", "jobs/final", post=final_post)
        dag.add_final_job(final)

        configurator = TelemetryConfigurator(self.config)
        configurator.prepare(prefix=self.prefix)
        configurator.configure(dag)
        # Running it again must not change anything.
        configurator.configure(dag)

        self.assertEqual(job1.cmds["transfer_input_files"], "../../../payload-log.json")
        self.assertEqual(job1.cmds["transfer_output_files"], "payload-log.json")
        self.assertEqual(job1.cmds["transfer_output_remaps"], '"payload-log.json=job1.payload-log.json"')
        self.assertEqual(
            job1.dagcmds["post"],
            {"executable": str(POST_SCRIPT), "arguments": _post_args("../../..", "job1")},
        )

        self.assertEqual(job2.cmds["transfer_input_files"], "/abs/input.txt,../../payload-log.json")
        self.assertEqual(job2.cmds["transfer_output_files"], "out.txt,payload-log.json")
        self.assertEqual(
            job2.cmds["transfer_output_remaps"],
            '"out.txt=/abs/out.txt;payload-log.json=job2.payload-log.json"',
        )

        self.assertEqual(job3.cmds["transfer_input_files"], "../../../../payload-log.json")
        self.assertEqual(job3.dagcmds["post"]["arguments"], _post_args("../../../..", "job3"))

        # The existing POST script is run by the new one.
        self.assertEqual(final.cmds["transfer_input_files"], "../../payload-log.json")
        self.assertEqual(
            final.dagcmds["post"],
            {
                "defer": "",
                "executable": str(POST_SCRIPT),
                "arguments": f"{_post_args('../..', 'final')} "
                "-- /pkg/final_post.sh final $DAG_STATUS $RETURN",
            },
        )

        for job in (noop, check, group):
            self.assertNotIn("transfer_input_files", job.cmds)
        self.assertNotIn("post", noop.dagcmds)
        self.assertNotIn("post", check.dagcmds)
        self.assertEqual(group.dagcmds["post"], group_post)


class TelemetryPostScriptTestCase(unittest.TestCase):
    """Unit tests for the POST script sending the telemetry data."""

    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        root = Path(self.tmpdir.name)
        self.root = root.resolve()
        # A fake log collector printing its working directory, environment,
        # and arguments.
        fake = root / "fake-collector"
        fake.write_text(
            "#!/bin/bash\n"
            'echo "cwd=$(pwd -P) log=$(readlink -f "$BPS_TLM_LOG") args=$*"\n'
            "exit ${FAKE_RC:-0}\n"
        )
        fake.chmod(0o755)
        settings = (
            f"telemetry_command=({fake} -c collector.yaml)\n"
            "telemetry_log_file=payload-log.json\n"
            "telemetry_timeout=10\n"
        )
        (root / "telemetry_settings.sh").write_text(settings)
        self.job_dir = root / "jobs" / "label"
        self.job_dir.mkdir(parents=True)
        for job in ("job", "job.with.dots"):
            (self.job_dir / f"{job}.payload-log.json").write_text('{"message": "hello"}\n')

    def tearDown(self):
        self.tmpdir.cleanup()

    def _run(self, job, ret, *chain, env=None):
        args = [str(POST_SCRIPT), "../..", job, str(ret), *chain]
        result = subprocess.run(args, cwd=self.job_dir, env=os.environ | (env or {}), check=False)
        output = (self.job_dir / f"{job}.telemetry.out").read_text()
        (self.job_dir / f"{job}.telemetry.out").unlink()
        return result.returncode, output

    def testIngest(self):
        """Test that the log is sent and the job's exit code is kept."""
        for job, ret in (("job", 0), ("job", 3), ("job.with.dots", 0)):
            with self.subTest(job=job, ret=ret):
                code, output = self._run(job, ret)
                self.assertEqual(code, ret)
                self.assertIn(
                    f"cwd={self.root} log={self.root}/jobs/label/{job}.payload-log.json "
                    "args=-c collector.yaml",
                    output,
                )

    def testIngestFailure(self):
        """Test that a failure to send the data does not fail the node."""
        code, output = self._run("job", 0, env={"FAKE_RC": "1"})
        self.assertEqual(code, 0)
        self.assertIn("WARNING", output)

    def testNoLog(self):
        """Test that a missing or empty log is skipped."""
        (self.job_dir / "empty.payload-log.json").touch()
        for job in ("missing", "empty"):
            with self.subTest(job=job):
                code, output = self._run(job, 0)
                self.assertEqual(code, 0)
                self.assertIn("nothing to send", output)
                self.assertNotIn("args=", output)

    def testNoSettings(self):
        """Test that missing settings do not fail the node."""
        (self.root / "telemetry_settings.sh").unlink()
        code, output = self._run("job", 3)
        self.assertEqual(code, 3)
        self.assertIn("WARNING: cannot read the telemetry settings", output)
        self.assertNotIn("args=", output)

    def testAbnormalReturn(self):
        """Test that the node fails if the job did not end normally."""
        code, _ = self._run("missing", -1004)
        self.assertEqual(code, 255)

    def testChain(self):
        """Test that another POST script decides the outcome of the node."""
        code, output = self._run("job", 0, "--", "/bin/sh", "-c", "exit 7")
        self.assertEqual(code, 7)
        self.assertIn("args=", output)


if __name__ == "__main__":
    unittest.main()
