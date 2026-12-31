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

"""Unit tests for prepare utility functions."""

import logging
import os
import shutil
import subprocess
import unittest
from copy import deepcopy
from unittest.mock import patch

from htcondor2 import classad
from networkx import is_isomorphic

from lsst.ctrl.bps import (
    BPS_DEFAULTS,
    BPS_SEARCH_ORDER,
    BpsConfig,
    GenericWorkflow,
    GenericWorkflowExec,
    GenericWorkflowFile,
    GenericWorkflowJob,
)
from lsst.ctrl.bps.htcondor import lssthtc, prepare_utils
from lsst.ctrl.bps.htcondor.htcondor_config import HTC_DEFAULTS_URI
from lsst.ctrl.bps.tests.gw_test_utils import (
    make_3_label_workflow,
    make_3_label_workflow_groups_sort,
    make_lazy_workflow,
)
from lsst.daf.butler import Config
from lsst.utils.tests import temporaryDirectory

logger = logging.getLogger("lsst.ctrl.bps.htcondor")

TESTDIR = os.path.abspath(os.path.dirname(__file__))


class TranslateJobCmdsTestCase(unittest.TestCase):
    """Test _translate_job_cmds method."""

    def setUp(self):
        self.gw_exec = GenericWorkflowExec("test_exec", "/dummy/dir/pipetask")
        self.cached_vals = {
            "profile": {},
            "bpsUseShared": True,
            "memoryLimit": 32768,
            "bpsMakeCommand": True,
            "bpsUseHTCEnvironment": True,
        }

    def testRetryUnlessNone(self):
        gwjob = GenericWorkflowJob("retryUnless", "label1", executable=self.gw_exec)
        gwjob.retry_unless_exit = None
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertNotIn("retry_until", htc_commands)

    def testRetryUnlessInt(self):
        gwjob = GenericWorkflowJob("retryUnlessInt", "label1", executable=self.gw_exec)
        gwjob.retry_unless_exit = 3
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(int(htc_commands["retry_until"]), gwjob.retry_unless_exit)

    def testRetryUnlessList(self):
        gwjob = GenericWorkflowJob("retryUnlessList", "label1", executable=self.gw_exec)
        gwjob.retry_unless_exit = [1, 2]
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["retry_until"], "member(ExitCode, {1,2})")

    def testRetryUnlessBad(self):
        gwjob = GenericWorkflowJob("retryUnlessBad", "label1", executable=self.gw_exec)
        gwjob.retry_unless_exit = "1,2,3"
        with self.assertRaises(ValueError) as cm:
            _ = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertIn("retryUnlessExit", str(cm.exception))

    def testEnvironmentBasic(self):
        gwjob = GenericWorkflowJob("jobEnvironment", "label1", executable=self.gw_exec)
        gwjob.environment = {"TEST_INT": "1", "TEST_STR": "TWO"}
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["environment"], "TEST_INT='1' TEST_STR='TWO'")

    def testEnvironmentSpaces(self):
        gwjob = GenericWorkflowJob("jobEnvironment", "label1", executable=self.gw_exec)
        gwjob.environment = {"TEST_SPACES": "spacey value"}
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["environment"], "TEST_SPACES='spacey value'")

    def testEnvironmentSingleQuotes(self):
        gwjob = GenericWorkflowJob("jobEnvironment", "label1", executable=self.gw_exec)
        gwjob.environment = {"TEST_SINGLE_QUOTES": "spacey 'quoted' value"}
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["environment"], "TEST_SINGLE_QUOTES='spacey ''quoted'' value'")

    def testEnvironmentDoubleQuotes(self):
        gwjob = GenericWorkflowJob("jobEnvironment", "label1", executable=self.gw_exec)
        gwjob.environment = {"TEST_DOUBLE_QUOTES": 'spacey "double" value'}
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["environment"], """TEST_DOUBLE_QUOTES='spacey ""double"" value'""")

    def testEnvironmentWithEnvVars(self):
        gwjob = GenericWorkflowJob("jobEnvironment", "label1", executable=self.gw_exec)
        gwjob.environment = {"TEST_ENV_VAR": "<ENV:CTRL_BPS_DIR>/tests"}
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["environment"], "TEST_ENV_VAR='$ENV(CTRL_BPS_DIR)/tests'")

    def testPeriodicRelease(self):
        gwjob = GenericWorkflowJob("periodicRelease", "label1", executable=self.gw_exec)
        gwjob.request_memory = 2048
        gwjob.memory_multiplier = 2
        gwjob.number_of_retries = 3
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        release = (
            "JobStatus == 5 && NumJobStarts <= JobMaxRetries && "
            "(HoldReasonCode =?= 12 || (HoldReasonCode =?= 34 && "
            "(HoldReasonSubCode =?= 0 || HoldReasonSubCode =?= 102) || "
            "HoldReasonCode =?= 3 && HoldReasonSubCode =?= 34) && "
            "min({int(2048 * pow(2, NumJobStarts - 1)), 32768}) < 32768)"
        )
        self.assertEqual(htc_commands["periodic_release"], release)

    def testPeriodicRemoveNoRetries(self):
        gwjob = GenericWorkflowJob("periodicRelease", "label1", executable=self.gw_exec)
        gwjob.request_memory = 2048
        gwjob.memory_multiplier = 1
        gwjob.number_of_retries = 0
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        remove = "JobStatus == 5 && (NumJobStarts > JobMaxRetries)"
        self.assertEqual(htc_commands["periodic_remove"], remove)
        self.assertEqual(htc_commands["max_retries"], 0)

    def testConcurrencyLimit(self):
        gwjob = GenericWorkflowJob("concurrencyLimit", "label1", executable=self.gw_exec)
        gwjob.concurrency_limit = "db_limit"
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        lssthtc.HTCJob("concurrencyLimit").add_job_cmds(htc_commands)  # Raises for unknown commands.
        self.assertEqual(htc_commands["concurrency_limits"], "db_limit")

    def testProfileJobCommands(self):
        requirement_str = 'Machine == "node01.cluster.local"'
        gwjob = GenericWorkflowJob("requirements", "label1", executable=self.gw_exec)
        gwjob.request_memory = 2048
        gwjob.memory_multiplier = 1
        gwjob.number_of_retries = 0
        gwjob.profile = {"requirements": requirement_str}
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, None, gwjob)
        self.assertEqual(htc_commands["requirements"], requirement_str)

    def testProfileCached(self):
        requirement_str = 'Machine == "node01.cluster.local"'
        gwjob = GenericWorkflowJob("requirements", "label1", executable=self.gw_exec)
        gwjob.request_memory = 2048
        gwjob.memory_multiplier = 1
        gwjob.number_of_retries = 0
        cached_vals = dict(self.cached_vals)
        cached_vals["profile"] = {"requirements": requirement_str}
        htc_commands = prepare_utils._translate_job_cmds(cached_vals, None, gwjob)
        self.assertEqual(htc_commands["requirements"], requirement_str)

    def testArgumentsReplaceWmsVars(self):
        gwjob = GenericWorkflowJob("job1", "label1", executable=self.gw_exec)
        gw = GenericWorkflow("test1")
        gw.add_job(gwjob)
        gwjob.request_cpus = 1
        gwjob.request_memory = 2048
        gwjob.arguments = "run-qbb repo test.qg --summary /a/b/t/jobs/c/d/job-<WMS:attemptNum>-summary.json"
        new_arguments = "run-qbb repo test.qg --summary /a/b/t/jobs/c/d/job-$$([NumJobStarts])-summary.json"
        htc_commands = prepare_utils._translate_job_cmds(self.cached_vals, gw, gwjob)
        self.assertEqual(htc_commands["arguments"], new_arguments)


class TranslateCommandLineTestCase(unittest.TestCase):
    """Test _translate_command_line method."""

    def setUp(self):
        self.gw_exec = GenericWorkflowExec("test_exec", "/dummy/dir/pipetask")
        self.cached_vals = {"bpsUseShared": True, "bpsMakeCommand": True, "bpsUseHTCEnvironment": True}

    def _make_job(self, name="job1", executable=None, arguments=None):
        gwjob = GenericWorkflowJob(name, "label1", executable=executable or self.gw_exec)
        gw = GenericWorkflow("test1")
        gw.add_job(gwjob)
        if arguments is not None:
            gwjob.arguments = arguments
        return gw, gwjob

    def testMakeCommandBasic(self):
        # Default bpsMakeCommand (True), no executable transfer, no arguments.
        gw, gwjob = self._make_job()
        jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["getenv"], "True")
        self.assertEqual(jobcmds["executable"], "/dummy/dir/pipetask")
        self.assertNotIn("transfer_executable", jobcmds)
        self.assertNotIn("arguments", jobcmds)

    def testMakeCommandTransferExecutable(self):
        gw_exec = GenericWorkflowExec("test_exec", "/dummy/dir/pipetask", transfer_executable=True)
        gw, gwjob = self._make_job(executable=gw_exec)
        jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["transfer_executable"], "True")
        self.assertEqual(jobcmds["executable"], "/dummy/dir/pipetask")

    def testMakeCommandExecutableEnvVar(self):
        # Environment placeholders in the executable are converted to HTCondor
        # env syntax when the executable is not transferred.
        gw_exec = GenericWorkflowExec("test_exec", "<ENV:CTRL_BPS_DIR>/bin/pipetask")
        gw, gwjob = self._make_job(executable=gw_exec)
        jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["executable"], "$ENV(CTRL_BPS_DIR)/bin/pipetask")

    def testMakeCommandBareExecutableResolvedViaPath(self):
        # A bare executable name (no path, no env var) is resolved to its
        # full path via PATH because HTCondor resolves the executable
        # relative to the job sandbox, not via PATH.
        resolved = shutil.which("sh")
        self.assertIsNotNone(resolved, "test requires 'sh' on PATH")
        gw_exec = GenericWorkflowExec("sh", "sh")
        gw, gwjob = self._make_job(executable=gw_exec)
        jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["executable"], resolved)

    def testMakeCommandBareExecutableNotOnPath(self):
        # A bare executable name that cannot be found on PATH is left as is.
        gw_exec = GenericWorkflowExec("nosuchcmd", "nosuchcmd_xyzzy")
        gw, gwjob = self._make_job(executable=gw_exec)
        with self.assertLogs(level="WARNING") as cm_log:
            jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertRegex(cm_log.output[0], "Could not resolve executable 'nosuchcmd_xyzzy' on PATH.*")
        self.assertEqual(jobcmds["executable"], "nosuchcmd_xyzzy")

    def testMakeCommandArguments(self):
        # Arguments should have cmd, wms, file, and env placeholders replaced.
        gw, gwjob = self._make_job(arguments="run <FILE:qg> --attempt <WMS:attemptNum> {opt}")
        gwjob.cmdvals = {"opt": "X"}
        gwfile = GenericWorkflowFile("qg", src_uri="/path/to/test.qg", wms_transfer=True, job_shared=True)
        gw.add_job_inputs(gwjob.name, [gwfile])
        jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["arguments"], "run /path/to/test.qg --attempt $$([NumJobStarts]) X")

    def testPayloadCommandBasic(self):
        # bpsMakeCommand False wraps the payloadCommand in /bin/bash -c.
        gw, gwjob = self._make_job(arguments="run -b repo")
        cached_vals = {
            "bpsUseShared": True,
            "bpsMakeCommand": False,
            "payloadCommand": "setup; {gwjobCommand}",
        }
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["executable"], "/bin/bash")
        self.assertEqual(jobcmds["transfer_executable"], "False")
        self.assertNotIn("getenv", jobcmds)
        self.assertEqual(jobcmds["arguments"], "-c 'setup; /dummy/dir/pipetask run -b repo'")

    def testPayloadCommandNoArguments(self):
        # No argument to the gwjob command
        gw, gwjob = self._make_job(arguments="")
        cached_vals = {
            "bpsUseShared": True,
            "bpsMakeCommand": False,
            "payloadCommand": "setup; {gwjobCommand}",
        }
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["executable"], "/bin/bash")
        self.assertEqual(jobcmds["transfer_executable"], "False")
        self.assertNotIn("getenv", jobcmds)
        self.assertEqual(jobcmds["arguments"], "-c 'setup; /dummy/dir/pipetask '")

    def testPayloadCommandStripsNewlines(self):
        gw, gwjob = self._make_job(arguments="run")
        cached_vals = {
            "bpsUseShared": True,
            "bpsMakeCommand": False,
            "payloadCommand": "setup;\n{gwjobCommand}",
        }
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["arguments"], "-c 'setup;/dummy/dir/pipetask run'")

    def testPayloadCommandExecutableEnvVar(self):
        # Environment placeholders in the executable use shell syntax here.
        gw_exec = GenericWorkflowExec("test_exec", "<ENV:CTRL_BPS_DIR>/bin/pipetask")
        gw, gwjob = self._make_job(executable=gw_exec, arguments="go")
        cached_vals = {"bpsUseShared": True, "bpsMakeCommand": False, "payloadCommand": "{gwjobCommand}"}
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["arguments"], "-c '${CTRL_BPS_DIR}/bin/pipetask go'")

    def testPayloadCommandTransferExecutable(self):
        # Transferred executable is added to the job inputs and chmod'd.
        gw_exec = GenericWorkflowExec("test_exec", "/dummy/dir/pipetask", transfer_executable=True)
        gw, gwjob = self._make_job(executable=gw_exec, arguments="sub")
        cached_vals = {"bpsUseShared": True, "bpsMakeCommand": False, "payloadCommand": "{gwjobCommand}"}
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["arguments"], "-c 'chmod u+x pipetask; ./pipetask sub'")
        input_names = [f.name for f in gw.get_job_inputs(gwjob.name, data=True)]
        self.assertIn("test_exec", input_names)

    def testEnvironment(self):
        gw, gwjob = self._make_job()
        gwjob.environment = {"TEST_INT": 1, "TEST_STR": "TWO"}
        jobcmds = prepare_utils._translate_command_line(self.cached_vals, gw, gwjob)
        self.assertEqual(jobcmds["environment"], "TEST_INT='1' TEST_STR='TWO'")

    def testPayloadCommandEnvironmentShell(self):
        # Exports in commands, no environment in jobcmds
        gw_exec = GenericWorkflowExec("test_exec", "<ENV:CTRL_BPS_DIR>/bin/pipetask")
        gw, gwjob = self._make_job(executable=gw_exec, arguments="go")
        gwjob.environment = {"TEST_ENV_VAR": "<ENV:CTRL_BPS_DIR>/tests"}
        cached_vals = {
            "bpsUseShared": True,
            "bpsMakeCommand": False,
            "bpsUseHTCEnvironment": False,
            "payloadCommand": "{gwjobExports} {gwjobCommand}",
        }
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        self.assertIn('export TEST_ENV_VAR=""${CTRL_BPS_DIR}/tests"";', jobcmds["arguments"])
        self.assertNotIn("environment", jobcmds)

    def testPayloadCommandQuotes(self):
        # The shell gets the values and arguments unchanged in one script.
        gw_exec = GenericWorkflowExec("test_exec", "printf")
        gw, gwjob = self._make_job(executable=gw_exec, arguments="'%s|' \"$ONE\" \"$TWO\" 'visit = 5'")
        gwjob.environment = {"ONE": "spacey 'quoted' \"value\" \\", "TWO": "<ENV:TEST_BASE>/a b"}
        cached_vals = {
            "bpsUseShared": True,
            "bpsMakeCommand": False,
            "bpsUseHTCEnvironment": False,
            "payloadCommand": "{gwjobExports} {gwjobCommand}",
        }
        jobcmds = prepare_utils._translate_command_line(cached_vals, gw, gwjob)
        # Split the arguments like HTCondor, after the outer double quotes.
        ad = classad.ClassAd({"Arguments": jobcmds["arguments"].replace('""', '"')})
        arguments = classad.ExprTree("argsToList(Arguments, 2)").eval(ad)
        result = subprocess.run(
            ["/bin/bash", *arguments], env={"TEST_BASE": "/base"}, capture_output=True, text=True, check=True
        )
        self.assertEqual(result.stdout, "spacey 'quoted' \"value\" \\|/base/a b|visit = 5|")


class TranslateDagCmdsTestCase(unittest.TestCase):
    """Test _translate_dag_cmds method."""

    def setUp(self):
        self.gw_exec = GenericWorkflowExec("test_exec", "/dummy/dir/pipetask")

    def testPriority(self):
        gwjob = GenericWorkflowJob("priority", "label1", executable=self.gw_exec)
        gwjob.priority = 100
        dag_commands = prepare_utils._translate_dag_cmds(gwjob)
        self.assertEqual(dag_commands["priority"], 100)


class GroupToSubdagTestCase(unittest.TestCase):
    """Test _group_to_subdag function."""

    def testBlocking(self):
        gw = make_3_label_workflow_groups_sort("test1", True)
        gwjob = gw.get_job("group_order1_10001")
        config = BpsConfig(
            {},
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
        )

        htc_job = prepare_utils._group_to_subdag(config, gwjob, "the_prefix")
        self.assertEqual(len(htc_job.subdag), len(gwjob))


class GatherSiteValuesTestCase(unittest.TestCase):
    """Test _gather_site_values function."""

    def testAllThere(self):
        config = BpsConfig(
            {},
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
        )
        compute_site = "notThere"
        results = prepare_utils._gather_site_values(config, compute_site)
        self.assertEqual(results["memoryLimit"], BPS_DEFAULTS["memoryLimit"])

    def testNotSpecified(self):
        config = BpsConfig(
            {},
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        compute_site = "notThere"
        results = prepare_utils._gather_site_values(config, compute_site)
        self.assertEqual(results["memoryLimit"], BPS_DEFAULTS["memoryLimit"])

    def testAttrsProfile(self):
        test_values = {
            "bpsNodeset": "DEVSET",
            "site": {
                "mycomputer": {
                    "profile": {
                        "condor": {
                            "requirements": '( TARGET.Nodeset == "{bpsNodeset}" )',
                            "+JobNodeset": "{bpsNodeset}",
                        }
                    }
                }
            },
        }
        config = BpsConfig(
            test_values,
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_site_values(config, "mycomputer")
        self.assertEqual(results["profile"], {"requirements": '( TARGET.Nodeset == "DEVSET" )'})
        self.assertEqual(results["attrs"], {"JobNodeset": "DEVSET"})


class GatherLabelValuesTestCase(unittest.TestCase):
    """Test _gather_labels_values function."""

    def testClusterLabel(self):
        # Test cluster value overrides pipetask.
        config = BpsConfig(
            {
                "cluster": {
                    "label1": {
                        "releaseExpr": "cluster_val",
                        "overwriteJobFiles": False,
                        "profile": {"condor": {"prof_val1": 3}},
                    }
                },
                "pipetask": {"label1": {"releaseExpr": "pipetask_val"}},
                "site": {"site1": {}},
            },
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, "label1")
        self.assertEqual(
            results,
            {
                "attrs": {},
                "profile": {"prof_val1": 3},
                "releaseExpr": "cluster_val",
                "overwriteJobFiles": False,
                "bpsMakeCommand": True,
                "bpsUseHTCEnvironment": True,
                "bpsUseShared": True,
                "memoryLimit": 491520,
            },
        )

    def testPipetaskLabel(self):
        label = "label1"
        config = BpsConfig(
            {
                "pipetask": {
                    "label1": {
                        "releaseExpr": "pipetask_val",
                        "overwriteJobFiles": False,
                        "profile": {"condor": {"prof_val1": 3}},
                    }
                },
                "site": {"site1": {}},
            },
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, label)
        self.assertEqual(
            results,
            {
                "attrs": {},
                "bpsMakeCommand": True,
                "bpsUseHTCEnvironment": True,
                "bpsUseShared": True,
                "memoryLimit": 491520,
                "overwriteJobFiles": False,
                "profile": {"prof_val1": 3},
                "releaseExpr": "pipetask_val",
            },
        )

    def testNoSection(self):
        label = "notThere"
        config = BpsConfig(
            {"site": {"site1": {}}},
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, label)
        self.assertEqual(
            results,
            {
                "attrs": {},
                "profile": {},
                "overwriteJobFiles": True,
                "bpsMakeCommand": True,
                "bpsUseHTCEnvironment": True,
                "bpsUseShared": True,
                "memoryLimit": 491520,
            },
        )

    def testNoOverwriteSpecified(self):
        label = "notthere"
        config = BpsConfig(
            {"site": {"site1": {}}, "memoryLimit": 491520},
            search_order=BPS_SEARCH_ORDER,
            defaults={},
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, label)
        self.assertEqual(
            results,
            {
                "attrs": {},
                "profile": {},
                "overwriteJobFiles": True,
                "bpsMakeCommand": True,
                "bpsUseHTCEnvironment": True,
                "bpsUseShared": False,
                "memoryLimit": 491520,
            },
        )

    def testFinalJob(self):
        label = "finalJob"
        config = BpsConfig(
            {"site": {"site1": {}}, "finalJob": {"profile": {"condor": {"prof_val2": 6, "+attr_val1": 5}}}},
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, label)
        self.assertEqual(
            results,
            {
                "attrs": {"attr_val1": 5},
                "profile": {"prof_val2": 6},
                "overwriteJobFiles": False,
                "bpsMakeCommand": True,
                "bpsUseHTCEnvironment": True,
                "bpsUseShared": True,
                "memoryLimit": 491520,
            },
        )

    def testGlobalNodeset(self):
        config = BpsConfig(
            {"nodeset": "global_node_set_{campaign}", "campaign": "DRP"},
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, "label1")
        self.assertEqual(results["nodeset"], "global_node_set_DRP")

    def testSiteNodeset(self):
        config = BpsConfig(
            {
                "nodeset": "global_node_set_{campaign}",
                "campaign": "DRP",
                "site": {"fr": {"nodeset": "fr_node_set_{campaign}", "siteVar": "frSiteVal"}},
                "computeSite": "fr",
            },
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, "label1")
        self.assertEqual(results["nodeset"], "fr_node_set_DRP")
        self.assertEqual(results["siteVar"], "frSiteVal")

    def testBpsMakeCommandFalse(self):
        config = BpsConfig(
            {
                "bpsMakeCommand": False,
            },
            search_order=BPS_SEARCH_ORDER,
            defaults=BPS_DEFAULTS,
            wms_service_class_fqn="lsst.ctrl.bps.htcondor.HTCondorService",
        )
        results = prepare_utils._gather_label_values(config, "label1")
        self.assertIn("payloadCommand", results)
        self.assertIn("gwjobCommand", results["payloadCommand"])


class CreateCheckJobTestCase(unittest.TestCase):
    """Test _create_check_job function."""

    def testSuccess(self):
        group_job_name = "group_order1_val1a"
        job_label = "order1"
        job = prepare_utils._create_check_job(group_job_name, job_label, {})
        self.assertIn(group_job_name, job.name)
        self.assertEqual(job.label, job_label)
        self.assertIn("check_group_status.sub", job.subfile)
        self.assertNotIn("job_nodeset", job.dagcmds["vars"])

    def testNodeSetSuccess(self):
        group_job_name = "group_order1_val1a"
        job_label = "order1"
        job = prepare_utils._create_check_job(group_job_name, job_label, {"nodeset": "custom_nodeset"})
        self.assertIn(group_job_name, job.name)
        self.assertEqual(job.label, job_label)
        self.assertIn("check_group_status.sub", job.subfile)
        self.assertIn("job_nodeset", job.dagcmds["vars"])


class CreatePeriodicReleaseExprTestCase(unittest.TestCase):
    """Test _create_periodic_release_expr function."""

    def setUp(self):
        self.maxDiff = None

    def testNoReleaseExpr(self):
        results = prepare_utils._create_periodic_release_expr(2048, 1, 32768, "")
        self.assertEqual(results, "")

    def testMultiplierNone(self):
        results = prepare_utils._create_periodic_release_expr(2048, None, 32768, "")
        self.assertEqual(results, "")

    def testJustMemoryReleaseExpr(self):
        self.maxDiff = None  # so test error shows entire strings
        results = prepare_utils._create_periodic_release_expr(2048, 2, 32768, "")
        truth = (
            "JobStatus == 5 && NumJobStarts <= JobMaxRetries && "
            "(HoldReasonCode =?= 12 || "
            "(HoldReasonCode =?= 34 && "
            "(HoldReasonSubCode =?= 0 || HoldReasonSubCode =?= 102) || "
            "HoldReasonCode =?= 3 && HoldReasonSubCode =?= 34) && "
            "min({int(2048 * pow(2, NumJobStarts - 1)), 32768}) < 32768)"
        )
        self.assertEqual(results, truth)

    def testJustUserReleaseExpr(self):
        results = prepare_utils._create_periodic_release_expr(2048, 1, 32768, "True")
        truth = (
            "JobStatus == 5 && NumJobStarts <= JobMaxRetries && "
            "(HoldReasonCode =?= 12 || HoldReasonCode =!= 1 && True)"
        )
        self.assertEqual(results, truth)

    def testJustUserReleaseExprMultiplierNone(self):
        results = prepare_utils._create_periodic_release_expr(2048, None, 32768, "True")
        truth = (
            "JobStatus == 5 && NumJobStarts <= JobMaxRetries && "
            "(HoldReasonCode =?= 12 || HoldReasonCode =!= 1 && True)"
        )
        self.assertEqual(results, truth)

    def testMemoryAndUserReleaseExpr(self):
        self.maxDiff = None  # so test error shows entire strings
        results = prepare_utils._create_periodic_release_expr(2048, 2, 32768, "True")
        truth = (
            "JobStatus == 5 && NumJobStarts <= JobMaxRetries && "
            "(HoldReasonCode =?= 12 || (HoldReasonCode =?= 34 && "
            "(HoldReasonSubCode =?= 0 || HoldReasonSubCode =?= 102) || "
            "HoldReasonCode =?= 3 && HoldReasonSubCode =?= 34) && "
            "min({int(2048 * pow(2, NumJobStarts - 1)), 32768}) < 32768 || "
            "HoldReasonCode =!= 1 && True)"
        )
        self.assertEqual(results, truth)


class CreatePeriodicRemoveExprTestCase(unittest.TestCase):
    """Test _create_periodic_release_expr function."""

    def testBasicRemoveExpr(self):
        """Function assumes only called if max_retries >= 0."""
        results = prepare_utils._create_periodic_remove_expr(2048, 1, 32768)
        truth = "JobStatus == 5 && (NumJobStarts > JobMaxRetries)"
        self.assertEqual(results, truth)

    def testBasicRemoveExprMultiplierNone(self):
        """Function assumes only called if max_retries >= 0."""
        results = prepare_utils._create_periodic_remove_expr(2048, None, 32768)
        truth = "JobStatus == 5 && (NumJobStarts > JobMaxRetries)"
        self.assertEqual(results, truth)

    def testMemoryRemoveExpr(self):
        self.maxDiff = None  # so test error shows entire strings
        results = prepare_utils._create_periodic_remove_expr(2048, 2, 32768)
        truth = (
            "JobStatus == 5 && (NumJobStarts > JobMaxRetries || "
            "((HoldReasonCode =?= 34 && "
            "(HoldReasonSubCode =?= 0 || HoldReasonSubCode =?= 102) || "
            "HoldReasonCode =?= 3 && HoldReasonSubCode =?= 34) && "
            "min({int(2048 * pow(2, NumJobStarts - 1)), 32768}) == 32768))"
        )
        self.assertEqual(results, truth)


class MemoryHoldExprTestCase(unittest.TestCase):
    """Evaluate the memory-scaling expressions against hold codes."""

    # (HoldReasonCode, HoldReasonSubCode) -> whether it means "out of memory".
    HOLDS = {
        (34, 0): True,  # HTCondor before late 24.0 releases
        (34, 102): True,  # HTCondor late 24.0+: memory exceeded
        (3, 34): True,  # the plugin's own on_exit_hold
        (34, 104): False,  # disk exceeded: more memory won't help
        (12, 2): False,  # transfer output failed
        (1, 0): False,  # held by user
    }

    def _eval(self, expr, ad_values):
        ad = classad.ClassAd(ad_values)
        return classad.ExprTree(expr).eval(ad)

    def testRelease(self):
        expr = prepare_utils._create_periodic_release_expr(2048, 2, 32768, "")
        for (code, subcode), is_memory in self.HOLDS.items():
            with self.subTest(code=code, subcode=subcode):
                ad = {
                    "JobStatus": 5,
                    "NumJobStarts": 1,
                    "JobMaxRetries": 3,
                    "HoldReasonCode": code,
                    "HoldReasonSubCode": subcode,
                }
                # Transfer-output holds are released for their own reason.
                self.assertEqual(self._eval(expr, ad), is_memory or code == 12)

    def testRemoveAtLimit(self):
        expr = prepare_utils._create_periodic_remove_expr(2048, 2, 4096)
        for (code, subcode), is_memory in self.HOLDS.items():
            with self.subTest(code=code, subcode=subcode):
                ad = {
                    "JobStatus": 5,
                    "NumJobStarts": 2,  # already ran with the 4096 limit
                    "JobMaxRetries": 3,
                    "HoldReasonCode": code,
                    "HoldReasonSubCode": subcode,
                }
                self.assertEqual(self._eval(expr, ad), is_memory)

    def testRequestMemory(self):
        expr = prepare_utils._create_request_memory_expr(2048, 2, 32768)
        for (code, subcode), is_memory in self.HOLDS.items():
            with self.subTest(code=code, subcode=subcode):
                ad = {
                    "LastJobStatus": 5,
                    "NumJobStarts": 1,
                    "MemoryUsage": 100,
                    "LastHoldReasonCode": code,
                    "LastHoldReasonSubCode": subcode,
                }
                self.assertEqual(self._eval(expr, ad), 4096 if is_memory else 2048)

    def testRequestMemoryFirstRun(self):
        expr = prepare_utils._create_request_memory_expr(2048, 2, 32768)
        self.assertEqual(self._eval(expr, {"NumJobStarts": 0}), 2048)


class HandleJobOutputsTestCase(unittest.TestCase):
    """Test _handle_job_outputs function."""

    def setUp(self):
        self.job_name = "test_job"
        self.out_prefix = "/test/prefix"

    def tearDown(self):
        pass

    def testNoOutputsSharedFilesystem(self):
        """Test with shared filesystem and no outputs."""
        mock_workflow = unittest.mock.Mock()
        mock_workflow.get_job_outputs.return_value = []

        result = prepare_utils._handle_job_outputs(mock_workflow, self.job_name, True, self.out_prefix)

        self.assertEqual(result, {"transfer_output_files": '""'})

    def testWithOutputsSharedFilesystem(self):
        """Test with shared filesystem and outputs present (still empty)."""
        mock_workflow = unittest.mock.Mock()
        mock_workflow.get_job_outputs.return_value = [
            GenericWorkflowFile(name="output.txt", src_uri="/path/to/output.txt")
        ]

        result = prepare_utils._handle_job_outputs(mock_workflow, self.job_name, True, self.out_prefix)

        self.assertEqual(result, {"transfer_output_files": '""'})

    def testNoOutputsNoSharedFilesystem(self):
        """Test without shared filesystem and no outputs."""
        mock_workflow = unittest.mock.Mock()
        mock_workflow.get_job_outputs.return_value = []

        result = prepare_utils._handle_job_outputs(mock_workflow, self.job_name, False, self.out_prefix)

        self.assertEqual(result, {"transfer_output_files": '""'})

    def testWithAnOutputNoSharedFilesystem(self):
        """Test without shared filesystem and single output file."""
        mock_workflow = unittest.mock.Mock()
        mock_workflow.get_job_outputs.return_value = [
            GenericWorkflowFile(name="output.txt", src_uri="/path/to/output.txt")
        ]

        result = prepare_utils._handle_job_outputs(mock_workflow, self.job_name, False, self.out_prefix)

        expected = {
            "transfer_output_files": "output.txt",
            "transfer_output_remaps": '"output.txt=/path/to/output.txt"',
        }
        self.assertEqual(result, expected)

    def testWithOutputsNoSharedFilesystem(self):
        """Test without shared filesystem and multiple output files."""
        mock_workflow = unittest.mock.Mock()
        mock_workflow.get_job_outputs.return_value = [
            GenericWorkflowFile(name="output1.txt", src_uri="/path/output1.txt"),
            GenericWorkflowFile(name="output2.txt", src_uri="/another/path/output2.txt"),
        ]

        result = prepare_utils._handle_job_outputs(mock_workflow, self.job_name, False, self.out_prefix)

        expected = {
            "transfer_output_files": "output1.txt,output2.txt",
            "transfer_output_remaps": '"output1.txt=/path/output1.txt;output2.txt=/another/path/output2.txt"',
        }
        self.assertEqual(result, expected)

    @patch("lsst.ctrl.bps.htcondor.prepare_utils._LOG")
    def testLogging(self, mock_log):
        mock_workflow = unittest.mock.Mock()
        mock_workflow.get_job_outputs.return_value = [
            GenericWorkflowFile(name="output.txt", src_uri="/path/to/output.txt")
        ]

        prepare_utils._handle_job_outputs(mock_workflow, self.job_name, False, self.out_prefix)

        self.assertTrue(mock_log.debug.called)
        debug_calls = mock_log.debug.call_args_list
        self.assertTrue(any("src_uri=" in str(call) for call in debug_calls))
        self.assertTrue(any("transfer_output_files=" in str(call) for call in debug_calls))
        self.assertTrue(any("transfer_output_remaps=" in str(call) for call in debug_calls))


class CreateJobTestCase(unittest.TestCase):
    """Test _create_job function."""

    def setUp(self):
        self.generic_workflow = make_3_label_workflow("test1", True)
        self.template = "{label}/{tract}/{patch}/{band}/{subfilter}/{physical_filter}/{visit}/{exposure}"

    def testNoOverwrite(self):
        cached_values = {
            "bpsUseShared": True,
            "overwriteJobFiles": False,
            "memoryLimit": 491520,
            "profile": {},
            "attrs": {},
        }
        gwjob = self.generic_workflow.get_final()
        out_prefix = "submit"
        htc_job = prepare_utils._create_job(
            self.template, cached_values, self.generic_workflow, gwjob, out_prefix
        )
        self.assertEqual(htc_job.name, gwjob.name)
        self.assertEqual(htc_job.label, gwjob.label)
        self.assertIn("NumJobStarts", htc_job.cmds["output"])
        self.assertIn("NumJobStarts", htc_job.cmds["error"])
        self.assertNotIn("NumJobStarts", htc_job.cmds["log"])
        self.assertTrue(htc_job.cmds["error"].endswith(".out"))
        self.assertTrue(htc_job.cmds["output"].endswith(".out"))
        self.assertTrue(htc_job.cmds["log"].endswith(".log"))

    def testNodesetWithNoRequirements(self):
        cached_values = {
            "bpsUseShared": True,
            "overwriteJobFiles": False,
            "memoryLimit": 491520,
            "profile": {},
            "attrs": {},
            "nodeset": "set1",
        }
        gwjob = self.generic_workflow.get_job("label1_10002_11")
        out_prefix = "temp"
        htc_job = prepare_utils._create_job(
            self.template, cached_values, self.generic_workflow, gwjob, out_prefix
        )
        self.assertEqual(htc_job.cmds["requirements"], '( Target.Nodeset == "set1" )')
        self.assertEqual(htc_job.attrs["JobNodeset"], "set1")

    def testNodesetWithRequirements(self):
        cached_values = {
            "bpsUseShared": True,
            "overwriteJobFiles": False,
            "memoryLimit": 491520,
            "profile": {"requirements": "dummy_val == 3"},
            "attrs": {},
            "nodeset": "set1",
        }
        gwjob = self.generic_workflow.get_job("label1_10002_11")
        out_prefix = "temp"
        htc_job = prepare_utils._create_job(
            self.template, cached_values, self.generic_workflow, gwjob, out_prefix
        )
        self.assertEqual(htc_job.cmds["requirements"], '(dummy_val == 3) && ( Target.Nodeset == "set1" )')
        self.assertEqual(htc_job.attrs["JobNodeset"], "set1")


class ReplaceWmsVarsTestCase(unittest.TestCase):
    """Test _replace_wms_vars function."""

    def testNoWmsVar(self):
        orig_string = "whatever <Other:notThere> whatnot"
        updated_string = prepare_utils._replace_wms_vars(orig_string)
        self.assertEqual(orig_string, updated_string)

    def testAttemptNum(self):
        orig_string = "whatever <WMS:attemptNum> whatnot"
        updated_string = prepare_utils._replace_wms_vars(orig_string)
        self.assertEqual("whatever $$([NumJobStarts]) whatnot", updated_string)

    def testUnrecognized(self):
        orig_string = "whatever <WMS:notThere> whatnot"
        with self.assertLogs(level="INFO") as cm_log:
            with self.assertRaises(KeyError):
                _ = prepare_utils._replace_wms_vars(orig_string)
        self.assertRegex(cm_log.output[0], "Unrecognized WMS placeholder: notThere")


class UpdateJobSummaryTestCase(unittest.TestCase):
    """Test _update_job_summary function."""

    def setUp(self):
        self.run = "u_testuser_DM-53494_20260220T001651Z"
        self.filename = f"{self.run}_ctrl.info.json"
        self.data = {
            "mycomputer": {
                "24390.0": {
                    "ClusterId": 24390,
                    "GlobalJobId": "mycomputer#24390.0#1771546612",
                    "bps_run": f"{self.run}_ctrl",
                    "bps_isjob": "True",
                    "bps_payload": "DM-53494",
                    "bps_project": "dev",
                    "bps_runsite": "site1",
                    "bps_campaign": "ci_rc2",
                    "bps_operator": "testuser",
                    "bps_run_quanta": "",
                    "bps_job_summary": "buildQuantumGraph:1;preparePayloadWorkflow:1;dummyJob:1",
                    "bps_wms_service": "lsst.ctrl.bps.htcondor.htcondor_service.HTCondorService",
                    "bps_wms_workflow": "lsst.ctrl.bps.htcondor.htcondor_workflow.HTCondorWorkflow",
                    "bps_wms_config_path": "dagman.conf",
                }
            }
        }
        self.mapping = f"{self.run}:preparePayloadWorkflow"
        self.add_summary = "pipetaskInit:1;isr:6;finalJob:1"

    def testLazyMapping(self):
        dag_info = deepcopy(self.data)
        dag_info["mycomputer"]["24390.0"]["bps_lazy_mapping"] = self.mapping
        with temporaryDirectory() as tmp_dir:
            lssthtc.write_dag_info(f"{tmp_dir}/{self.filename}", dag_info)

            prepare_utils._update_job_summary(self.run, self.add_summary, str(tmp_dir))

            _, results = lssthtc.read_dag_info(str(tmp_dir))
            self.assertEqual(
                results["mycomputer"]["24390.0"]["bps_job_summary"],
                f"buildQuantumGraph:1;preparePayloadWorkflow:1;{self.add_summary};dummyJob:1",
            )

    def testNoLazyMapping(self):
        # No bps_lazy_mapping at all
        with temporaryDirectory() as tmp_dir:
            lssthtc.write_dag_info(f"{tmp_dir}/{self.filename}", self.data)

            prepare_utils._update_job_summary(self.run, self.add_summary, str(tmp_dir))

            _, results = lssthtc.read_dag_info(str(tmp_dir))
            self.assertEqual(
                results["mycomputer"]["24390.0"]["bps_job_summary"],
                f"{self.data['mycomputer']['24390.0']['bps_job_summary']};{self.add_summary}",
            )

    def testNoEntryLazyMapping(self):
        # bps_lazy_mapping exists, but doesn't include this job
        dag_info = deepcopy(self.data)
        dag_info["mycomputer"]["24390.0"]["bps_lazy_mapping"] = "other:preparePayloadWorkflow"
        with temporaryDirectory() as tmp_dir:
            lssthtc.write_dag_info(f"{tmp_dir}/{self.filename}", dag_info)

            prepare_utils._update_job_summary(self.run, self.add_summary, str(tmp_dir))

            _, results = lssthtc.read_dag_info(str(tmp_dir))
            self.assertEqual(
                results["mycomputer"]["24390.0"]["bps_job_summary"],
                f"{self.data['mycomputer']['24390.0']['bps_job_summary']};{self.add_summary}",
            )


class ReplaceCmdVarsTestCase(unittest.TestCase):
    """Test _replace_cmd_vars function."""

    def testKeyError(self):
        gwjob = GenericWorkflowJob("job1", "label1")
        with self.assertLogs(level="DEBUG") as cm_log:
            with self.assertRaisesRegex(KeyError, ".*notthere.*"):
                _ = prepare_utils._replace_cmd_vars("{notthere}", gwjob)
            self.assertRegex(cm_log.output[0], ".*replacement for 'notthere' not provided.*")


class GenericWorkflowToHTCondorDAG(unittest.TestCase):
    """Test _generic_workflow_to_htcondor_dag function."""

    def testRegularWorkflow(self):
        timestamp = "20260130T211713Z"
        generic_workflow = make_3_label_workflow("test1", True)
        config = BpsConfig(
            {
                "bpsUseShared": True,
                "overwriteJobFiles": False,
                "profile": {"requirements": "dummy_val == 3"},
                "attrs": {},
                "nodeset": "set1",  # this shouldn't be used with auto-provisioning
                "provisionResources": True,
                "provisioning": {"provisioningMaxWallTime": 1200},
                "bps_defined": {"timestamp": timestamp},
                "saveHTCdot": True,
            },
            defaults=Config(HTC_DEFAULTS_URI),
        )

        results = prepare_utils._generic_workflow_to_htcondor_dag(config, generic_workflow, "/mock_dir")
        self.assertTrue(generic_workflow.run_attrs.items() <= results.graph["attr"].items())
        self.assertIsNotNone(results.graph["final_job"])
        self.assertTrue(is_isomorphic(results, generic_workflow))
        self.assertTrue(results.graph["write_dot"])

    def testLazyWorkflow(self):
        timestamp = "20260130T211713Z"
        generic_workflow = make_lazy_workflow("test1", True)
        config = BpsConfig(
            {
                "bpsUseShared": True,
                "overwriteJobFiles": False,
                "profile": {"requirements": "dummy_val == 3"},
                "attrs": {},
                "nodeset": "set1",  # this shouldn't be used with auto-provisioning
                "provisionResources": True,
                "provisioning": {"provisioningMaxWallTime": 1200},
                "bps_defined": {"timestamp": timestamp},
            },
            defaults=Config(HTC_DEFAULTS_URI),
        )

        results = prepare_utils._generic_workflow_to_htcondor_dag(config, generic_workflow, "/mock_dir")
        self.assertTrue(generic_workflow.run_attrs.items() <= results.graph["attr"].items())
        self.assertIsNotNone(results.graph["final_job"])
        # Can't test isomorphic because HTCDag will have additional job for
        # the lazy dagman job.
        self.assertTrue(generic_workflow.nodes <= results.nodes)
        self.assertFalse(results.graph["write_dot"])


if __name__ == "__main__":
    unittest.main()
