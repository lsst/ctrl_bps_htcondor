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
"""Unit tests for classes and functions in lssthtc.py."""

import io
import logging
import os
import pathlib
import stat
import tempfile
import unittest
from shutil import copy2, copytree, ignore_patterns, rmtree, which
from unittest.mock import patch

from htcondor2 import Collector, JobStatus, Schedd

from lsst.ctrl.bps import BpsConfig
from lsst.ctrl.bps.bps_utils import chdir
from lsst.ctrl.bps.htcondor import dagman_configurator, htcondor_config, lssthtc
from lsst.daf.butler import Config
from lsst.utils.tests import temporaryDirectory

from .dag_test_utils import LOCATE_SUCCESS, ConstraintMatch, ScheddMatch, make_lazy_dag

logger = logging.getLogger("lsst.ctrl.bps.htcondor")
TESTDIR = os.path.abspath(os.path.dirname(__file__))


class TestLsstHtc(unittest.TestCase):
    """Test basic usage."""

    def testHtcEscapeInt(self):
        self.assertEqual(lssthtc.htc_escape(100), 100)

    def testHtcEscapeDouble(self):
        self.assertEqual(lssthtc.htc_escape('"double"'), '""double""')

    def testHtcEscapeSingle(self):
        self.assertEqual(lssthtc.htc_escape("'single'"), "''single''")

    def testHtcEscapeNoSideEffect(self):
        val = "'val'"
        self.assertEqual(lssthtc.htc_escape(val), "''val''")
        self.assertEqual(val, "'val'")

    def testHtcEscapeQuot(self):
        self.assertEqual(lssthtc.htc_escape("&quot;val&quot;"), '"val"')


class HtcTweakJobInfoTestCase(unittest.TestCase):
    """Test the function responsible for massaging job information."""

    def setUp(self):
        self.log_dir = tempfile.TemporaryDirectory()
        self.log_dirname = pathlib.Path(self.log_dir.name)
        self.job = {
            "Cluster": 1,
            "Proc": 0,
            "Iwd": str(self.log_dirname),
            "Owner": self.log_dirname.owner(),
            "MyType": None,
            "TerminatedNormally": True,
        }

    def tearDown(self):
        self.log_dir.cleanup()

    def testDirectAssignments(self):
        lssthtc.htc_tweak_log_info(self.log_dirname, self.job)
        self.assertEqual(self.job["ClusterId"], self.job["Cluster"])
        self.assertEqual(self.job["ProcId"], self.job["Proc"])
        self.assertEqual(self.job["Iwd"], str(self.log_dirname))
        self.assertEqual(self.job["Owner"], self.log_dirname.owner())

    def testIncompatibleAdPassThru(self):
        # Passing a job ad with insufficient information should be a no-op.
        expected = {"foo": "bar"}
        result = dict(expected)
        lssthtc.htc_tweak_log_info(self.log_dirname, result)
        self.assertEqual(result, expected)

    def testJobStatusAssignmentJobAbortedEvent(self):
        job = self.job | {"MyType": "JobAbortedEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.REMOVED)

    def testJobStatusAssignmentExecuteEvent(self):
        job = self.job | {"MyType": "ExecuteEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.RUNNING)

    def testJobStatusAssignmentSubmitEvent(self):
        job = self.job | {"MyType": "SubmitEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.IDLE)

    def testJobStatusAssignmentJobHeldEvent(self):
        job = self.job | {"MyType": "JobHeldEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.HELD)

    def testJobStatusAssignmentJobTerminatedEvent(self):
        job = self.job | {"MyType": "JobTerminatedEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.COMPLETED)

    def testJobStatusAssignmentPostScriptTerminatedEvent(self):
        job = self.job | {"MyType": "PostScriptTerminatedEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.COMPLETED)

    def testJobStatusAssignmentReleaseEventMainDagJob(self):
        job = self.job | {"MyType": "JobReleaseEvent"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], JobStatus.RUNNING)

    def testJobStatusAssignmentReleaseEventForNodeJob(self):
        job = self.job | {"MyType": "JobReleaseEvent", "DAGNodeName": "test_payload_job"}
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertTrue("JobStatus" in job)
        self.assertEqual(job["JobStatus"], None)

    def testAddingExitStatusSuccess(self):
        job = self.job | {
            "MyType": "JobTerminatedEvent",
            "ExitBySignal": False,
            "ReturnValue": 1,
        }
        lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertIn("ExitBySignal", job)
        self.assertIs(job["ExitBySignal"], False)
        self.assertIn("ExitCode", job)
        self.assertEqual(job["ExitCode"], 1)

    def testAddingExitStatusFailure(self):
        job = self.job | {
            "MyType": "JobHeldEvent",
        }
        with self.assertLogs(logger=logger, level="ERROR") as cm:
            lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertIn("Could not determine exit status", cm.output[0])

    def testLoggingUnknownLogEvent(self):
        job = self.job | {"MyType": "Foo"}
        with self.assertLogs(logger=logger, level="DEBUG") as cm:
            lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertIn("Unknown log event", cm.output[1])

    def testMissingKey(self):
        job = self.job
        del job["Cluster"]
        with self.assertRaises(KeyError) as cm:
            lssthtc.htc_tweak_log_info(self.log_dirname, job)
        self.assertEqual(str(cm.exception), "'Cluster'")


class HtcCheckDagmanOutputTestCase(unittest.TestCase):
    """Test htc_check_dagman_output function."""

    def test_missing_output_file(self):
        with temporaryDirectory() as tmp_dir:
            with self.assertRaises(FileNotFoundError):
                _ = lssthtc.htc_check_dagman_output(tmp_dir)

    def test_permissions_output_file(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/test_tmpdir_abort.dag.dagman.out", tmp_dir)
            os.chmod(f"{tmp_dir}/test_tmpdir_abort.dag.dagman.out", 0o200)
            print(os.stat(f"{tmp_dir}/test_tmpdir_abort.dag.dagman.out"))
            results = lssthtc.htc_check_dagman_output(tmp_dir)
            os.chmod(f"{tmp_dir}/test_tmpdir_abort.dag.dagman.out", 0o600)
            self.assertIn("Could not read dagman output file", results)

    def test_submit_failure(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/bad_submit.dag.dagman.out", tmp_dir)
            results = lssthtc.htc_check_dagman_output(tmp_dir)
            self.assertIn("Warn: Job submission issues (last: ", results)

    def test_tmpdir_abort(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/test_tmpdir_abort.dag.dagman.out", tmp_dir)
            results = lssthtc.htc_check_dagman_output(tmp_dir)
            self.assertIn("Cannot submit from /tmp", results)

    def test_no_messages(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/test_no_messages.dag.dagman.out", tmp_dir)
            results = lssthtc.htc_check_dagman_output(tmp_dir)
            self.assertEqual("", results)

    def test_missing_warning(self):
        with temporaryDirectory() as tmp_dir:
            with open(os.path.join(tmp_dir, "test_missing_warning.dag.dagman.out"), "w") as fh:
                print(
                    "01/01/26 01:01:01 ERROR: Warning is fatal error because of DAGMAN_USE_STRICT setting",
                    file=fh,
                )
            results = lssthtc.htc_check_dagman_output(tmp_dir)
            self.assertIn("Missing warning", results)


class SummarizeDagTestCase(unittest.TestCase):
    """Test summarize_dag function."""

    def test_no_dag_file(self):
        with temporaryDirectory() as tmp_dir:
            summary, job_name_to_pipetask, job_name_to_type = lssthtc.summarize_dag(tmp_dir)
            self.assertFalse(len(job_name_to_pipetask))
            self.assertFalse(len(job_name_to_type))
            self.assertFalse(summary)

    def test_success(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/good.dag", tmp_dir)
            summary, job_name_to_label, job_name_to_type = lssthtc.summarize_dag(tmp_dir)
            self.assertEqual(summary, "pipetaskInit:1;label1:1;label2:1;label3:1;finalJob:1")
            self.assertEqual(
                job_name_to_label,
                {
                    "pipetaskInit": "pipetaskInit",
                    "0682f8f9-12f0-40a5-971e-8b30c7231e5c_label1_val1_val2": "label1",
                    "d0305e2d-f164-4a85-bd24-06afe6c84ed9_label2_val1_val2": "label2",
                    "2806ecc9-1bba-4362-8fff-ab4e6abb9f83_label3_val1_val2": "label3",
                    "finalJob": "finalJob",
                },
            )
            self.assertEqual(
                job_name_to_type,
                {
                    "pipetaskInit": lssthtc.WmsNodeType.PAYLOAD,
                    "0682f8f9-12f0-40a5-971e-8b30c7231e5c_label1_val1_val2": lssthtc.WmsNodeType.PAYLOAD,
                    "d0305e2d-f164-4a85-bd24-06afe6c84ed9_label2_val1_val2": lssthtc.WmsNodeType.PAYLOAD,
                    "2806ecc9-1bba-4362-8fff-ab4e6abb9f83_label3_val1_val2": lssthtc.WmsNodeType.PAYLOAD,
                    "finalJob": lssthtc.WmsNodeType.FINAL,
                },
            )

    def test_service(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_problems/tiny_problems.dag", tmp_dir)
            summary, job_name_to_label, job_name_to_type = lssthtc.summarize_dag(tmp_dir)
            self.assertEqual(summary, "pipetaskInit:1;label1:2;label2:2;finalJob:1")
            self.assertEqual(
                job_name_to_label,
                {
                    "pipetaskInit": "pipetaskInit",
                    "057c8caf-66f6-4612-abf7-cdea5b666b1b_label1_val1a_val2b": "label1",
                    "4a7f478b-2e9b-435c-a730-afac3f621658_label1_val1a_val2a": "label1",
                    "40040b97-606d-4997-98d3-e0493055fe7e_label2_val1a_val2b": "label2",
                    "696ee50d-e711-40d6-9caf-ee29ae4a656d_label2_val1a_val2a": "label2",
                    "finalJob": "finalJob",
                    "provisioningJob": "provisioningJob",
                },
            )
            self.assertEqual(
                job_name_to_type,
                {
                    "pipetaskInit": lssthtc.WmsNodeType.PAYLOAD,
                    "057c8caf-66f6-4612-abf7-cdea5b666b1b_label1_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "4a7f478b-2e9b-435c-a730-afac3f621658_label1_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "40040b97-606d-4997-98d3-e0493055fe7e_label2_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "696ee50d-e711-40d6-9caf-ee29ae4a656d_label2_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "finalJob": lssthtc.WmsNodeType.FINAL,
                    "provisioningJob": lssthtc.WmsNodeType.SERVICE,
                },
            )

    def test_noop(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/noop_running_1/noop_running_1.dag", tmp_dir)
            summary, job_name_to_label, job_name_to_type = lssthtc.summarize_dag(tmp_dir)
            self.assertEqual(
                set(summary.split(";")),
                {"pipetaskInit:1", "label1:6", "label2:6", "label3:6", "label4:6", "label5:6", "finalJob:1"},
            )
            self.assertEqual(
                job_name_to_label,
                {
                    "label1_val1a_val2a": "label1",
                    "label1_val1a_val2b": "label1",
                    "label1_val1b_val2a": "label1",
                    "label1_val1b_val2b": "label1",
                    "label1_val1c_val2a": "label1",
                    "label1_val1c_val2b": "label1",
                    "label2_val1a_val2a": "label2",
                    "label2_val1a_val2b": "label2",
                    "label2_val1b_val2a": "label2",
                    "label2_val1b_val2b": "label2",
                    "label2_val1c_val2a": "label2",
                    "label2_val1c_val2b": "label2",
                    "label3_val1a_val2a": "label3",
                    "label3_val1a_val2b": "label3",
                    "label3_val1b_val2a": "label3",
                    "label3_val1b_val2b": "label3",
                    "label3_val1c_val2a": "label3",
                    "label3_val1c_val2b": "label3",
                    "label4_val1a_val2a": "label4",
                    "label4_val1a_val2b": "label4",
                    "label4_val1b_val2a": "label4",
                    "label4_val1b_val2b": "label4",
                    "label4_val1c_val2a": "label4",
                    "label4_val1c_val2b": "label4",
                    "label5_val1a_val2a": "label5",
                    "label5_val1a_val2b": "label5",
                    "label5_val1b_val2a": "label5",
                    "label5_val1b_val2b": "label5",
                    "label5_val1c_val2a": "label5",
                    "label5_val1c_val2b": "label5",
                    "finalJob": "finalJob",
                    "pipetaskInit": "pipetaskInit",
                    "wms_noop_order1_val1a": "order1",
                    "wms_noop_order1_val1b": "order1",
                },
            )
            self.assertEqual(
                job_name_to_type,
                {
                    "label1_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "finalJob": lssthtc.WmsNodeType.FINAL,
                    "pipetaskInit": lssthtc.WmsNodeType.PAYLOAD,
                    "wms_noop_order1_val1a": lssthtc.WmsNodeType.NOOP,
                    "wms_noop_order1_val1b": lssthtc.WmsNodeType.NOOP,
                },
            )

    def test_subdags(self):
        self.maxDiff = None
        with temporaryDirectory() as tmp_dir:
            submit_dir = os.path.join(tmp_dir, "group_running_1")
            copytree(f"{TESTDIR}/data/group_running_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            summary, job_name_to_label, job_name_to_type = lssthtc.summarize_dag(submit_dir)
            self.assertEqual(
                set(summary.split(";")),
                {"pipetaskInit:1", "label1:6", "label2:6", "label3:6", "label4:6", "label5:6", "finalJob:1"},
            )

            self.assertEqual(
                job_name_to_label,
                {
                    "pipetaskInit": "pipetaskInit",
                    "label1_val1b_val2a": "label1",
                    "label1_val1c_val2a": "label1",
                    "label1_val1a_val2b": "label1",
                    "label1_val1b_val2b": "label1",
                    "label1_val1c_val2b": "label1",
                    "label1_val1a_val2a": "label1",
                    "label2_val1a_val2b": "label2",
                    "label2_val1a_val2a": "label2",
                    "label2_val1b_val2a": "label2",
                    "label2_val1b_val2b": "label2",
                    "label2_val1c_val2a": "label2",
                    "label2_val1c_val2b": "label2",
                    "label3_val1b_val2a": "label3",
                    "label3_val1c_val2a": "label3",
                    "label3_val1a_val2b": "label3",
                    "label3_val1b_val2b": "label3",
                    "label3_val1c_val2b": "label3",
                    "label3_val1a_val2a": "label3",
                    "label4_val1a_val2b": "label4",
                    "label4_val1a_val2a": "label4",
                    "label4_val1b_val2a": "label4",
                    "label4_val1b_val2b": "label4",
                    "label4_val1c_val2a": "label4",
                    "label4_val1c_val2b": "label4",
                    "label5_val1a_val2b": "label5",
                    "label5_val1a_val2a": "label5",
                    "label5_val1b_val2a": "label5",
                    "label5_val1b_val2b": "label5",
                    "label5_val1c_val2a": "label5",
                    "label5_val1c_val2b": "label5",
                    "finalJob": "finalJob",
                    "provisioningJob": "provisioningJob",
                    "wms_group_order1_val1a": "order1",
                    "wms_group_order1_val1b": "order1",
                    "wms_group_order1_val1c": "order1",
                    "wms_check_status_wms_group_order1_val1a": "order1",
                    "wms_check_status_wms_group_order1_val1b": "order1",
                    "wms_check_status_wms_group_order1_val1c": "order1",
                },
            )

            self.assertEqual(
                job_name_to_type,
                {
                    "pipetaskInit": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label1_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label2_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label3_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label4_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1a_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1a_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1b_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1b_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1c_val2a": lssthtc.WmsNodeType.PAYLOAD,
                    "label5_val1c_val2b": lssthtc.WmsNodeType.PAYLOAD,
                    "finalJob": lssthtc.WmsNodeType.FINAL,
                    "provisioningJob": lssthtc.WmsNodeType.SERVICE,
                    "wms_group_order1_val1a": lssthtc.WmsNodeType.SUBDAG,
                    "wms_group_order1_val1b": lssthtc.WmsNodeType.SUBDAG,
                    "wms_group_order1_val1c": lssthtc.WmsNodeType.SUBDAG,
                    "wms_check_status_wms_group_order1_val1a": lssthtc.WmsNodeType.SUBDAG_CHECK,
                    "wms_check_status_wms_group_order1_val1b": lssthtc.WmsNodeType.SUBDAG_CHECK,
                    "wms_check_status_wms_group_order1_val1c": lssthtc.WmsNodeType.SUBDAG_CHECK,
                },
            )


class ReadDagNodesLogTestCase(unittest.TestCase):
    """Test read_dag_nodes_log function."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def tearDown(self):
        rmtree(self.tmpdir, ignore_errors=True)

    def testFileMissing(self):
        with self.assertRaisesRegex(FileNotFoundError, "DAGMan node log not found in"):
            _ = lssthtc.read_dag_nodes_log(self.tmpdir)

    def testRegular(self):
        with temporaryDirectory() as tmp_dir:
            submit_dir = os.path.join(tmp_dir, "tiny_problems")
            copytree(f"{TESTDIR}/data/tiny_problems", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            results = lssthtc.read_dag_nodes_log(submit_dir)
            self.assertEqual(results["9231.0"]["Cluster"], 9231)
            self.assertEqual(results["9231.0"]["Proc"], 0)
            self.assertEqual(results["9231.0"]["ReturnValue"], 1)
            self.assertEqual(len(results), 6)

    def testSubdags(self):
        """Making sure it gets data from subdag dirs and doesn't
        fail if some subdags haven't started running yet.
        """
        with temporaryDirectory() as tmp_dir:
            submit_dir = os.path.join(tmp_dir, "group_running_1")
            copytree(f"{TESTDIR}/data/group_running_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            results = lssthtc.read_dag_nodes_log(submit_dir)
            # main dag
            self.assertEqual(results["10094.0"]["Cluster"], 10094)
            # subdag
            self.assertEqual(results["10112.0"]["Cluster"], 10112)
            self.assertEqual(results["10116.0"]["Cluster"], 10116)


class ReadNodeStatusTestCase(unittest.TestCase):
    """Test read_node_status function."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def tearDown(self):
        rmtree(self.tmpdir, ignore_errors=True)

    def testServiceJobNotSubmitted(self):
        # tiny_prov_no_submit files have successful workflow
        # but provisioningJob could not submit.
        copy2(f"{TESTDIR}/data/tiny_prov_no_submit/tiny_prov_no_submit.dag.nodes.log", self.tmpdir)
        copy2(f"{TESTDIR}/data/tiny_prov_no_submit/tiny_prov_no_submit.dag.dagman.log", self.tmpdir)
        copy2(f"{TESTDIR}/data/tiny_prov_no_submit/tiny_prov_no_submit.node_status", self.tmpdir)
        copy2(f"{TESTDIR}/data/tiny_prov_no_submit/tiny_prov_no_submit.dag", self.tmpdir)

        jobs = lssthtc.read_node_status(self.tmpdir)
        found = [
            id_
            for id_ in jobs
            if jobs[id_].get("wms_node_type", lssthtc.WmsNodeType.UNKNOWN) == lssthtc.WmsNodeType.SERVICE
        ]
        self.assertEqual(len(found), 1)
        self.assertEqual(jobs[found[0]]["DAGNodeName"], "provisioningJob")
        self.assertEqual(jobs[found[0]]["NodeStatus"], lssthtc.NodeStatus.NOT_READY)

    def testMissingStatusFile(self):
        copy2(f"{TESTDIR}/data/tiny_problems/tiny_problems.dag.nodes.log", self.tmpdir)
        copy2(f"{TESTDIR}/data/tiny_problems/tiny_problems.dag.dagman.log", self.tmpdir)
        copy2(f"{TESTDIR}/data/tiny_problems/tiny_problems.dag", self.tmpdir)

        jobs = lssthtc.read_node_status(self.tmpdir)
        self.assertEqual(len(jobs), 7)
        self.assertEqual(jobs["9230.0"]["DAGNodeName"], "pipetaskInit")
        self.assertEqual(jobs["9230.0"]["wms_node_type"], lssthtc.WmsNodeType.PAYLOAD)
        found = [
            id_
            for id_ in jobs
            if jobs[id_].get("wms_node_type", lssthtc.WmsNodeType.UNKNOWN) == lssthtc.WmsNodeType.SERVICE
        ]
        self.assertEqual(len(found), 1)
        self.assertEqual(jobs[found[0]]["DAGNodeName"], "provisioningJob")

    def testSubdagsRunning(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/group_running_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            jobs = lssthtc.read_node_status(submit_dir)
            self.assertEqual(len(jobs), 39)  # includes non-payload jobs
            # not guaranteed ids are same, so use names instead
            job_name_to_id = {}
            for id_, info in jobs.items():
                job_name_to_id[info.get("DAGNodeName", id_)] = id_
            job_type_to_names = {}
            for id_, info in jobs.items():
                job_type_to_names.setdefault(
                    info.get("wms_node_type", lssthtc.WmsNodeType.UNKNOWN), set()
                ).add(info.get("DAGNodeName", id_))

            # check counts
            self.assertNotIn(lssthtc.WmsNodeType.NOOP, job_type_to_names)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.PAYLOAD]), 31)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.FINAL]), 1)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.SERVICE]), 1)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.SUBDAG]), 3)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.SUBDAG_CHECK]), 3)

            # spot check some statuses
            self.assertEqual(
                jobs[job_name_to_id["label3_val1a_val2b"]]["NodeStatus"], lssthtc.NodeStatus.DONE
            )
            self.assertEqual(
                jobs[job_name_to_id["wms_group_order1_val1a"]]["NodeStatus"], lssthtc.NodeStatus.SUBMITTED
            )
            self.assertEqual(
                jobs[job_name_to_id["label5_val1a_val2a"]]["NodeStatus"], lssthtc.NodeStatus.NOT_READY
            )
            self.assertEqual(
                jobs[job_name_to_id["label2_val1a_val2a"]]["NodeStatus"], lssthtc.NodeStatus.DONE
            )

    def testSubdagsFailed(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/group_failed_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            jobs = lssthtc.read_node_status(submit_dir)
            self.assertEqual(len(jobs), 39)
            # not guaranteed ids are same, so use names instead
            job_name_to_id = {}
            for id_, info in jobs.items():
                job_name_to_id[info.get("DAGNodeName", id_)] = id_
            job_type_to_names = {}
            for id_, info in jobs.items():
                job_type_to_names.setdefault(
                    info.get("wms_node_type", lssthtc.WmsNodeType.UNKNOWN), set()
                ).add(info.get("DAGNodeName", id_))

            # check counts
            self.assertNotIn(lssthtc.WmsNodeType.NOOP, job_type_to_names)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.PAYLOAD]), 31)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.FINAL]), 1)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.SERVICE]), 1)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.SUBDAG]), 3)
            self.assertEqual(len(job_type_to_names[lssthtc.WmsNodeType.SUBDAG_CHECK]), 3)

            # spot check some statuses
            self.assertEqual(
                jobs[job_name_to_id["label3_val1a_val2b"]]["NodeStatus"], lssthtc.NodeStatus.DONE
            )
            self.assertEqual(
                jobs[job_name_to_id["wms_group_order1_val1a"]]["NodeStatus"], lssthtc.NodeStatus.DONE
            )
            self.assertEqual(
                jobs[job_name_to_id["label5_val1a_val2a"]]["NodeStatus"], lssthtc.NodeStatus.DONE
            )

            self.assertEqual(
                jobs[job_name_to_id["label5_val1b_val2a"]]["NodeStatus"], lssthtc.NodeStatus.FUTILE
            )
            self.assertEqual(
                jobs[job_name_to_id["wms_group_order1_val1b"]]["NodeStatus"], lssthtc.NodeStatus.DONE
            )
            self.assertEqual(
                jobs[job_name_to_id["wms_check_status_wms_group_order1_val1b"]]["NodeStatus"],
                lssthtc.NodeStatus.ERROR,
            )


class ReadSingleNodeStatusTestCase(unittest.TestCase):
    """Test read_single_node_status function."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def tearDown(self):
        rmtree(self.tmpdir, ignore_errors=True)

    def _copyFiles(self, data_subdir, suffixes):
        """Copy files with given suffixes from tests/data/<data_subdir>/."""
        for suffix in suffixes:
            copy2(f"{TESTDIR}/data/{data_subdir}/{data_subdir}{suffix}", self.tmpdir)

    def _jobNameToId(self, jobs):
        return {info["DAGNodeName"]: id_ for id_, info in jobs.items()}

    def testAllDone(self):
        self._copyFiles(
            "tiny_success",
            [".dag", ".dag.dagman.log", ".dag.nodes.log", ".node_status"],
        )
        filename = pathlib.Path(self.tmpdir) / "tiny_success.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        self.assertEqual(len(jobs), 5)
        name_to_id = self._jobNameToId(jobs)

        # All four submitted nodes are marked DONE.
        for name in [
            "pipetaskInit",
            "5bba27bd-8df7-4668-a9c5-e911192c5cdb_label1_val1_val2",
            "0b225f1f-6edf-4380-b546-76c97947a88f_label2_val1_val2",
            "finalJob",
        ]:
            self.assertIn(name, name_to_id, msg=f"Missing job {name}")
            self.assertEqual(
                jobs[name_to_id[name]]["NodeStatus"],
                lssthtc.NodeStatus.DONE,
                msg=f"Expected DONE for {name}",
            )

        # Service job not tracked by node_status; it came from the event log so
        # it has a real positive ClusterId but no NodeStatus field.
        self.assertIn("provisioningJob", name_to_id)
        self.assertGreater(jobs[name_to_id["provisioningJob"]]["ClusterId"], 0)

        # Spot-check labels and types.
        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["bps_job_label"], "pipetaskInit")
        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["wms_node_type"], lssthtc.WmsNodeType.PAYLOAD)
        self.assertEqual(jobs[name_to_id["finalJob"]]["wms_node_type"], lssthtc.WmsNodeType.FINAL)
        self.assertEqual(jobs[name_to_id["provisioningJob"]]["wms_node_type"], lssthtc.WmsNodeType.SERVICE)

        # DAGManJobID is populated from the dagman log for every job.
        for job in jobs.values():
            self.assertIn("DAGManJobID", job)

    def testMixedStatuses(self):
        self._copyFiles(
            "tiny_problems",
            [".dag", ".dag.dagman.log", ".dag.nodes.log", ".node_status"],
        )
        filename = pathlib.Path(self.tmpdir) / "tiny_problems.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        self.assertEqual(len(jobs), 7)
        name_to_id = self._jobNameToId(jobs)

        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["NodeStatus"], lssthtc.NodeStatus.DONE)
        self.assertEqual(
            jobs[name_to_id["057c8caf-66f6-4612-abf7-cdea5b666b1b_label1_val1a_val2b"]]["NodeStatus"],
            lssthtc.NodeStatus.ERROR,
        )
        self.assertEqual(
            jobs[name_to_id["4a7f478b-2e9b-435c-a730-afac3f621658_label1_val1a_val2a"]]["NodeStatus"],
            lssthtc.NodeStatus.DONE,
        )
        self.assertEqual(
            jobs[name_to_id["40040b97-606d-4997-98d3-e0493055fe7e_label2_val1a_val2b"]]["NodeStatus"],
            lssthtc.NodeStatus.FUTILE,
        )
        self.assertEqual(jobs[name_to_id["finalJob"]]["NodeStatus"], lssthtc.NodeStatus.ERROR)
        # Service job not tracked by node_status; came from event log so
        # it has a real positive ClusterId but no NodeStatus field.
        self.assertIn("provisioningJob", name_to_id)
        self.assertGreater(jobs[name_to_id["provisioningJob"]]["ClusterId"], 0)

    def testRunningWorkflow(self):
        self._copyFiles(
            "tiny_running",
            [".dag", ".dag.dagman.log", ".dag.nodes.log", ".node_status"],
        )
        filename = pathlib.Path(self.tmpdir) / "tiny_running.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        self.assertEqual(len(jobs), 5)
        name_to_id = self._jobNameToId(jobs)

        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["NodeStatus"], lssthtc.NodeStatus.DONE)
        self.assertEqual(
            jobs[name_to_id["ca27ea57-c014-44c1-838a-78c06bc3ec1b_label1_val1_val2"]]["NodeStatus"],
            lssthtc.NodeStatus.SUBMITTED,
        )
        self.assertEqual(
            jobs[name_to_id["dbf919fa-5453-4b05-8806-ad6390fda0a3_label2_val1_val2"]]["NodeStatus"],
            lssthtc.NodeStatus.NOT_READY,
        )
        self.assertEqual(jobs[name_to_id["finalJob"]]["NodeStatus"], lssthtc.NodeStatus.NOT_READY)
        # Service job appeared in the event log; has a real positive ClusterId.
        self.assertIn("provisioningJob", name_to_id)
        self.assertGreater(jobs[name_to_id["provisioningJob"]]["ClusterId"], 0)

    def testMissingNodeStatusFile(self):
        # Omit the .node_status file; jobs must be built from the event log
        # and dag.
        self._copyFiles(
            "tiny_problems",
            [".dag", ".dag.dagman.log", ".dag.nodes.log"],
        )
        filename = pathlib.Path(self.tmpdir) / "tiny_problems.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        self.assertEqual(len(jobs), 7)
        name_to_id = self._jobNameToId(jobs)

        # Jobs that appeared in the event log have real (positive) cluster IDs.
        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["DAGNodeName"], "pipetaskInit")
        self.assertGreater(jobs[name_to_id["pipetaskInit"]]["ClusterId"], 0)

        # The service job appeared in the event log and has a real positive ID.
        self.assertGreater(jobs[name_to_id["provisioningJob"]]["ClusterId"], 0)

        # All jobs carry the correct label and type from the dag file.
        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["wms_node_type"], lssthtc.WmsNodeType.PAYLOAD)
        self.assertEqual(jobs[name_to_id["provisioningJob"]]["wms_node_type"], lssthtc.WmsNodeType.SERVICE)

    def testMissingLogFiles(self):
        # Omit both log files; every job should get a fake negative ID.
        self._copyFiles("tiny_success", [".dag", ".node_status"])
        filename = pathlib.Path(self.tmpdir) / "tiny_success.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        self.assertEqual(len(jobs), 5)
        for job in jobs.values():
            self.assertLess(job["ClusterId"], 0)
            self.assertEqual(job["DAGManJobID"], lssthtc.MISSING_ID)

        # NodeStatus values from the node_status file must still be preserved.
        name_to_id = self._jobNameToId(jobs)
        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["NodeStatus"], lssthtc.NodeStatus.DONE)
        self.assertEqual(jobs[name_to_id["finalJob"]]["NodeStatus"], lssthtc.NodeStatus.DONE)
        self.assertEqual(jobs[name_to_id["provisioningJob"]]["NodeStatus"], lssthtc.NodeStatus.NOT_READY)

    def testPermissionLogFiles(self):
        # Check what happens if can't read dag log file.
        self._copyFiles("tiny_success", [".dag", ".node_status", ".dag.dagman.log"])
        filename = os.path.join(self.tmpdir, "tiny_success.dag.dagman.log")
        current_mode = os.stat(filename).st_mode
        no_read_mode = current_mode & ~stat.S_IRUSR & ~stat.S_IRGRP & ~stat.S_IROTH
        os.chmod(filename, no_read_mode)

        filename = pathlib.Path(self.tmpdir) / "tiny_success.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        self.assertEqual(len(jobs), 5)
        for job in jobs.values():
            self.assertLess(job["ClusterId"], 0)
            self.assertEqual(job["DAGManJobID"], lssthtc.MISSING_ID)

        # NodeStatus values from the node_status file must still be preserved.
        name_to_id = self._jobNameToId(jobs)
        self.assertEqual(jobs[name_to_id["pipetaskInit"]]["NodeStatus"], lssthtc.NodeStatus.DONE)
        self.assertEqual(jobs[name_to_id["finalJob"]]["NodeStatus"], lssthtc.NodeStatus.DONE)
        self.assertEqual(jobs[name_to_id["provisioningJob"]]["NodeStatus"], lssthtc.NodeStatus.NOT_READY)

    def testInitFakeId(self):
        # Verify fake IDs count down from the given starting value.
        self._copyFiles("tiny_success", [".dag", ".node_status"])
        filename = pathlib.Path(self.tmpdir) / "tiny_success.node_status"
        init_fake_id = -10
        jobs = lssthtc.read_single_node_status(filename, init_fake_id)

        self.assertEqual(len(jobs), 5)
        cluster_ids = [job["ClusterId"] for job in jobs.values()]
        # All IDs must be at most init_fake_id (i.e., -10 or lower).
        for cid in cluster_ids:
            self.assertLessEqual(cid, init_fake_id)
        # All IDs must be unique.
        self.assertEqual(len(set(cluster_ids)), len(cluster_ids))

    def testFromDagJobAttribute(self):
        self._copyFiles(
            "tiny_success",
            [".dag", ".dag.dagman.log", ".dag.nodes.log", ".node_status"],
        )
        filename = pathlib.Path(self.tmpdir) / "tiny_success.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        for id_, job in jobs.items():
            self.assertEqual(
                job["from_dag_job"],
                "wms_tiny_success",
                msg=f"Job {id_} has wrong from_dag_job",
            )

    def testServiceJobPlaceholder(self):
        self._copyFiles(
            "tiny_prov_no_submit",
            [".dag", ".dag.dagman.log", ".dag.nodes.log", ".node_status"],
        )
        filename = pathlib.Path(self.tmpdir) / "tiny_prov_no_submit.node_status"
        jobs = lssthtc.read_single_node_status(filename, -1)

        service_jobs = [
            (id_, info)
            for id_, info in jobs.items()
            if info.get("wms_node_type") == lssthtc.WmsNodeType.SERVICE
        ]
        self.assertEqual(len(service_jobs), 1)
        service_id, service_job = service_jobs[0]
        self.assertEqual(service_job["DAGNodeName"], "provisioningJob")
        self.assertEqual(service_job["NodeStatus"], lssthtc.NodeStatus.NOT_READY)
        self.assertLess(service_job["ClusterId"], 0)


class HTCJobTestCase(unittest.TestCase):
    """Test HTCJob methods."""

    def testWriteDagCommandsPayload(self):
        job = lssthtc.HTCJob(
            "job1",
            "label1",
            {"executable": "/bin/sleep", "arguments": "60", "log": "job1.log"},
            {"dir": "jobs/label1"},
        )
        job.subfile = "job1.sub"

        mockfh = io.StringIO()
        job.write_dag_commands(mockfh, "../..")
        self.assertIn('JOB job1 "job1.sub" DIR "../../jobs/label1"', mockfh.getvalue())

    def testWriteDagCommandsNotJob(self):
        # Testing giving command_name, no dag_rel_path and no dir
        job = lssthtc.HTCJob(
            "finalJob",
            "finalJob",
            {"executable": "/bin/sleep", "arguments": "60", "log": "job1.log"},
        )
        job.subfile = "jobs/finalJob/finalJob.sub"
        mockfh = io.StringIO()
        job.write_dag_commands(mockfh, "", "FINAL")
        self.assertIn('FINAL finalJob "jobs/finalJob/finalJob.sub"', mockfh.getvalue())

    def testWriteDagCommandsNoop(self):
        job = lssthtc.HTCJob("wms_noop_job1", "label1", {}, {"noop": True})
        job.subfile = "notthere.sub"
        mockfh = io.StringIO()
        job.write_dag_commands(mockfh, "")
        self.assertIn("NOOP", mockfh.getvalue())

    def testWriteSubmitFile(self):
        job = lssthtc.HTCJob(
            "job1",
            "label1",
            {"executable": "/bin/sleep", "arguments": "60", "log": "job1.log"},
        )
        with temporaryDirectory() as tmp_dir:
            filename = pathlib.Path(tmp_dir) / "label1/job1.sub"
            job.write_submit_file(filename.parent)
            self.assertTrue(filename.exists())
            # Try to make Submit object from file to find any syntax issues
            _ = lssthtc.htc_create_submit_from_file(filename)

    def testWriteSubmitFileExists(self):
        job = lssthtc.HTCJob(
            "job1",
            "label1",
            {"executable": "/bin/sleep", "arguments": "60", "log": "job1.log"},
        )
        with temporaryDirectory() as tmp_dir:
            filename = pathlib.Path(tmp_dir) / "job1.sub"
            job.subfile = filename
            with open(filename, "w"):
                pass  # make empty file
            job.write_submit_file(filename.parent)
            # make sure didn't overwrite file
            self.assertEqual(filename.stat().st_size, 0, "Incorrectly overwrote existing file")


class HtcWriteJobCommands(unittest.TestCase):
    """Test _htc_write_job_commands function."""

    def testAllCommands(self):
        dag_cmds = {
            "pre": {
                "defer": {"status": 1, "time": 120},
                "debug": {"filename": "debug_pre.txt", "type": "ALL"},
                "executable": "exec1",
                "arguments": "arg1 arg2",
            },
            "post": {
                "defer": {"status": 2, "time": 180},
                "debug": {"filename": "debug_post.txt", "type": "ALL"},
                "executable": "exec2",
                "arguments": "arg3 arg4",
            },
            "vars": {"num": 8, "spaces": "a space"},
            "pre_skip": "1",
            "retry": 3,
            "retry_unless_exit": 1,
            "abort_dag_on": {"node_exit": 100, "abort_exit": 4},
            "priority": 123,
        }

        truth = """SCRIPT DEFER 1 120 DEBUG debug_pre.txt ALL PRE job1 exec1 arg1 arg2
SCRIPT DEFER 2 180 DEBUG debug_post.txt ALL POST job1 exec2 arg3 arg4
VARS job1 num="8"
VARS job1 spaces="a space"
PRE_SKIP job1 1
RETRY job1 3 UNLESS-EXIT 1
ABORT-DAG-ON job1 100 RETURN 4
PRIORITY job1 123
"""
        mockfh = io.StringIO()
        lssthtc._htc_write_job_commands(mockfh, "job1", dag_cmds)
        self.assertEqual(mockfh.getvalue(), truth)

    def testPartialCommands(self):
        # Trigger skipping the inner if clauses.
        dag_cmds = {
            "pre": {
                "executable": "exec1",
            },
            "post": {
                "executable": "exec2",
            },
            "vars": {"num": 8, "spaces": "a space"},
            "pre_skip": "1",
            "retry": 3,
        }

        truth = """SCRIPT PRE job1 exec1
SCRIPT POST job1 exec2
VARS job1 num="8"
VARS job1 spaces="a space"
PRE_SKIP job1 1
RETRY job1 3
"""
        mockfh = io.StringIO()
        lssthtc._htc_write_job_commands(mockfh, "job1", dag_cmds)
        self.assertEqual(mockfh.getvalue(), truth)

    def testNoCommands(self):
        dag_cmds = {}
        mockfh = io.StringIO()
        lssthtc._htc_write_job_commands(mockfh, "job2", dag_cmds)
        self.assertEqual(mockfh.getvalue(), "")

    def testFinal(self):
        self.maxDiff = None
        dag_cmds = {
            "pre": {
                "defer": {"status": 1, "time": 120},
                "debug": {"filename": "debug_pre.txt", "type": "ALL"},
                "executable": "exec1",
                "arguments": "arg1 arg2",
            },
            "post": {
                "defer": {"status": 2, "time": 180},
                "debug": {"filename": "debug_post.txt", "type": "ALL"},
                "executable": "exec2",
                "arguments": "arg3 arg4",
            },
            "vars": {"num": 8, "spaces": "a space"},
            "pre_skip": "1",
            "retry": 3,
            "retry_unless_exit": 1,
            "abort_dag_on": {"node_exit": 100, "abort_exit": 4},
            "priority": 123,
        }

        truth = """SCRIPT DEFER 1 120 DEBUG debug_pre.txt ALL PRE finalJob exec1 arg1 arg2
SCRIPT DEFER 2 180 DEBUG debug_post.txt ALL POST finalJob exec2 arg3 arg4
VARS finalJob num="8"
VARS finalJob spaces="a space"
PRE_SKIP finalJob 1
"""
        mockfh = io.StringIO()
        lssthtc._htc_write_job_commands(mockfh, "finalJob", dag_cmds, "FINAL")
        self.assertEqual(mockfh.getvalue(), truth)


class HTCBackupFilesSinglePathTestCase(unittest.TestCase):
    """Test htc_backup_files_single_path function."""

    def testSrcDestSame(self):
        with temporaryDirectory() as tmp_dir:
            with self.assertRaisesRegex(
                RuntimeError, "Destination directory is same as the source directory"
            ):
                lssthtc.htc_backup_files_single_path(tmp_dir, tmp_dir)

    def testSuccess(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "the_src_dir"
            copytree(f"{TESTDIR}/data/tiny_success", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            backup_dir = test_tmp_dir / "the_dest_dir"
            backup_dir.mkdir()
            lssthtc.htc_backup_files_single_path(submit_dir, backup_dir)
            result_submit = []
            for root, _, files in os.walk(submit_dir):
                result_submit.extend([str(os.path.join(os.path.relpath(root, submit_dir), f)) for f in files])
            self.assertEqual(
                set(result_submit),
                {
                    "./tiny_success.dag.dagman.log",
                    "./tiny_success.dag.dagman.out",
                    "./tiny_success.dag",
                },
            )
            result_backup = []
            for root, _, files in os.walk(backup_dir):
                result_backup.extend([str(os.path.join(os.path.relpath(root, backup_dir), f)) for f in files])
            self.assertEqual(
                set(result_backup),
                {
                    "./tiny_success.info.json",
                    "./tiny_success.dag.metrics",
                    "./tiny_success.dag.nodes.log",
                    "./tiny_success.node_status",
                },
            )


class HTCBackupFilesTestCase(unittest.TestCase):
    """Test htc_backup_files function."""

    def testDirectoryNotFound(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            with self.assertRaises(FileNotFoundError):
                lssthtc.htc_backup_files(submit_dir)

    def testSuccess(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/tiny_success", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            lssthtc.htc_backup_files(submit_dir)
            result_submit = []
            for root, _, files in os.walk(submit_dir):
                result_submit.extend([str(os.path.join(os.path.relpath(root, submit_dir), f)) for f in files])
            self.assertEqual(
                set(result_submit),
                {
                    "./tiny_success.dag.dagman.log",
                    "./tiny_success.dag.dagman.out",
                    "./tiny_success.dag",
                    "000/tiny_success.info.json",
                    "000/tiny_success.dag.metrics",
                    "000/tiny_success.dag.nodes.log",
                    "000/tiny_success.node_status",
                },
            )

    def testDestNotInSubmitDir(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/tiny_problems", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            with self.assertLogs("lsst.ctrl.bps.htcondor", level="WARNING") as cm:
                lssthtc.htc_backup_files(submit_dir, test_tmp_dir / "backup")
            self.assertIn("Invalid backup location:", cm.output[-1])
            lssthtc.htc_backup_files(submit_dir)
            result_submit = []
            for root, _, files in os.walk(submit_dir):
                result_submit.extend([str(os.path.join(os.path.relpath(root, submit_dir), f)) for f in files])
            self.assertEqual(
                set(result_submit),
                {
                    "./tiny_problems.dag.dagman.log",
                    "./tiny_problems.dag.dagman.out",
                    "./tiny_problems.dag",
                    "./tiny_problems.dag.rescue001",
                    "001/tiny_problems.info.json",
                    "001/tiny_problems.dag.metrics",
                    "001/tiny_problems.dag.nodes.log",
                    "001/tiny_problems.node_status",
                },
            )

    def testDestInSubmitDir(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            backup_dir = submit_dir / "subdir"
            copytree(f"{TESTDIR}/data/tiny_problems", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            lssthtc.htc_backup_files(submit_dir, backup_dir)
            result_submit = []
            for root, _, files in os.walk(submit_dir):
                result_submit.extend([str(os.path.join(os.path.relpath(root, submit_dir), f)) for f in files])
            self.assertEqual(
                set(result_submit),
                {
                    "./tiny_problems.dag.dagman.log",
                    "./tiny_problems.dag.dagman.out",
                    "./tiny_problems.dag",
                    "./tiny_problems.dag.rescue001",
                    "subdir/001/tiny_problems.info.json",
                    "subdir/001/tiny_problems.dag.metrics",
                    "subdir/001/tiny_problems.dag.nodes.log",
                    "subdir/001/tiny_problems.node_status",
                },
            )

    def testRelativeSubdir(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/tiny_problems", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            lssthtc.htc_backup_files(submit_dir, "reldir")
            result_submit = []
            for root, _, files in os.walk(submit_dir):
                result_submit.extend([str(os.path.join(os.path.relpath(root, submit_dir), f)) for f in files])
            self.assertEqual(
                set(result_submit),
                {
                    "./tiny_problems.dag.dagman.log",
                    "./tiny_problems.dag.dagman.out",
                    "./tiny_problems.dag",
                    "./tiny_problems.dag.rescue001",
                    "reldir/001/tiny_problems.info.json",
                    "reldir/001/tiny_problems.dag.metrics",
                    "reldir/001/tiny_problems.dag.nodes.log",
                    "reldir/001/tiny_problems.node_status",
                },
            )

    def testSubdags(self):
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/group_failed_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            lssthtc.htc_backup_files(submit_dir)
            result_submit = []
            for root, _, files in os.walk(submit_dir):
                result_submit.extend([str(os.path.join(os.path.relpath(root, submit_dir), f)) for f in files])
            self.assertEqual(
                set(result_submit),
                {
                    "./group_failed_1.dag",
                    "./group_failed_1.dag.dagman.log",
                    "./group_failed_1.dag.dagman.out",
                    "./group_failed_1.dag.rescue001",
                    "subdags/wms_group_order1_val1a/group_order1_val1a.dag",
                    "subdags/wms_group_order1_val1a/group_order1_val1a.dag.dagman.log",
                    "subdags/wms_group_order1_val1a/group_order1_val1a.dag.dagman.out",
                    "subdags/wms_group_order1_val1a/group_order1_val1a.dag.nodes.log",
                    "subdags/wms_group_order1_val1a/group_order1_val1a.node_status",
                    "subdags/wms_group_order1_val1a/wms_group_order1_val1a.dag.post.out",
                    "subdags/wms_group_order1_val1a/wms_group_order1_val1a.status.txt",
                    "subdags/wms_group_order1_val1b/group_order1_val1b.dag",
                    "subdags/wms_group_order1_val1b/group_order1_val1b.dag.dagman.log",
                    "subdags/wms_group_order1_val1b/group_order1_val1b.dag.dagman.out",
                    "subdags/wms_group_order1_val1b/group_order1_val1b.dag.rescue001",
                    "subdags/wms_group_order1_val1c/group_order1_val1c.dag",
                    "subdags/wms_group_order1_val1c/group_order1_val1c.dag.dagman.log",
                    "subdags/wms_group_order1_val1c/group_order1_val1c.dag.dagman.out",
                    "subdags/wms_group_order1_val1c/group_order1_val1c.dag.nodes.log",
                    "subdags/wms_group_order1_val1c/group_order1_val1c.node_status",
                    "subdags/wms_group_order1_val1c/wms_group_order1_val1c.dag.post.out",
                    "subdags/wms_group_order1_val1c/wms_group_order1_val1c.status.txt",
                    "001/group_failed_1.dag.nodes.log",
                    "001/group_failed_1.info.json",
                    "001/group_failed_1.node_status",
                    "001/subdags/wms_group_order1_val1b/group_order1_val1b.dag.nodes.log",
                    "001/subdags/wms_group_order1_val1b/group_order1_val1b.node_status",
                    "001/subdags/wms_group_order1_val1b/wms_group_order1_val1b.status.txt",
                    "001/subdags/wms_group_order1_val1b/wms_group_order1_val1b.dag.post.out",
                },
            )


class UpdateRescueFileTestCase(unittest.TestCase):
    """Test _update_rescue_file function."""

    def testSuccess(self):
        self.maxDiff = None
        with temporaryDirectory() as tmp_dir:
            test_tmp_dir = pathlib.Path(tmp_dir)
            submit_dir = test_tmp_dir / "submit"
            copytree(f"{TESTDIR}/data/group_failed_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            rescue_file = submit_dir / "group_failed_1.dag.rescue001"
            failed_subdags = lssthtc._update_rescue_file(rescue_file)
            self.assertEqual(set(failed_subdags), {"wms_group_order1_val1b"})
            with open(rescue_file) as fh:
                lines = fh.readlines()
                results = "".join(lines)

            truth = """# Rescue DAG file, created after running
#   the u_testuser_DM-46294_group_fail_20250310T160455Z.dag DAG file
# Created 3/10/2025 16:08:56 UTC
# Rescue DAG version: 2.0.1 (partial)
#
# Total number of Nodes: 26
# Nodes premarked DONE: 21
# Nodes that failed: 2
#   wms_group_order1_val1b,finalJob,<ENDLIST>

DONE pipetaskInit
DONE label1_val1c_val2a
DONE label1_val1b_val2b
DONE label1_val1b_val2a
DONE label1_val1c_val2b
DONE label1_val1a_val2a
DONE label1_val1a_val2b
DONE label3_val1c_val2a
DONE label3_val1b_val2b
DONE label3_val1b_val2a
DONE label3_val1c_val2b
DONE label3_val1a_val2a
DONE label3_val1a_val2b
DONE wms_group_order1_val1a
DONE label5_val1a_val2a
DONE label5_val1a_val2b
DONE wms_group_order1_val1c
DONE label5_val1c_val2a
DONE label5_val1c_val2b
DONE wms_check_status_wms_group_order1_val1a
DONE wms_check_status_wms_group_order1_val1c
"""

            self.assertEqual(results, truth)


class ReadRescueHeadersTestCase(unittest.TestCase):
    """Test _read_rescue_headers function."""

    def testTypical(self):
        content = "# Header line 1\n# Header line 2\n\nDONE somenode\n"
        result = lssthtc._read_rescue_headers(io.StringIO(content))
        self.assertEqual(result, ["# Header line 1", "# Header line 2"])

    def testEmptyFile(self):
        result = lssthtc._read_rescue_headers(io.StringIO(""))
        self.assertEqual(result, [])

    def testOnlyHeaderLines(self):
        content = "# Line 1\n# Line 2\n# Line 3\n"
        result = lssthtc._read_rescue_headers(io.StringIO(content))
        self.assertEqual(result, ["# Line 1", "# Line 2", "# Line 3"])

    def testFirstLineNotComment(self):
        content = "DONE somenode\n# Header\n"
        result = lssthtc._read_rescue_headers(io.StringIO(content))
        self.assertEqual(result, [])

    def testWhitespaceStripped(self):
        content = "  # Header line 1  \n  # Header line 2  \n\n"
        result = lssthtc._read_rescue_headers(io.StringIO(content))
        self.assertEqual(result, ["# Header line 1", "# Header line 2"])


class WriteRescueHeadersTestCase(unittest.TestCase):
    """Test _write_rescue_headers function."""

    def testTypical(self):
        header_lines = ["# Header line 1", "# Header line 2", "# Header line 3"]
        outfh = io.StringIO()
        lssthtc._write_rescue_headers(header_lines, outfh)
        self.assertEqual(outfh.getvalue(), "# Header line 1\n# Header line 2\n# Header line 3\n\n")

    def testEmptyList(self):
        outfh = io.StringIO()
        lssthtc._write_rescue_headers([], outfh)
        self.assertEqual(outfh.getvalue(), "\n")

    def testSingleLine(self):
        outfh = io.StringIO()
        lssthtc._write_rescue_headers(["# Only line"], outfh)
        self.assertEqual(outfh.getvalue(), "# Only line\n\n")


class UpdateRescueHeadersTestCase(unittest.TestCase):
    """Test _update_rescue_headers function."""

    def testWithFailedSubdag(self):
        header_lines = [
            "# Total number of Nodes: 26",
            "# Nodes premarked DONE: 22",
            "# Nodes that failed: 2",
            "#   wms_check_status_wms_group_order1_val1b,finalJob,<ENDLIST>",
        ]
        result = lssthtc._update_rescue_headers(header_lines)
        self.assertEqual(result, ["wms_group_order1_val1b"])
        self.assertEqual(header_lines[1], "# Nodes premarked DONE: 21")
        self.assertEqual(header_lines[3], "#   wms_group_order1_val1b,finalJob,<ENDLIST>")

    def testNoSubdagFailures(self):
        header_lines = [
            "# Nodes premarked DONE: 5",
            "# Nodes that failed: 1",
            "#   finalJob,<ENDLIST>",
        ]
        result = lssthtc._update_rescue_headers(header_lines)
        self.assertEqual(result, [])
        self.assertEqual(header_lines[0], "# Nodes premarked DONE: 5")
        self.assertEqual(header_lines[2], "#   finalJob,<ENDLIST>")

    def testMultipleFailedSubdags(self):
        header_lines = [
            "# Nodes premarked DONE: 10",
            "# Nodes that failed: 3",
            "#   wms_check_status_subdag_a,wms_check_status_subdag_b,finalJob,<ENDLIST>",
        ]
        result = lssthtc._update_rescue_headers(header_lines)
        self.assertEqual(result, ["subdag_a", "subdag_b"])
        self.assertEqual(header_lines[0], "# Nodes premarked DONE: 8")
        self.assertEqual(header_lines[2], "#   subdag_a,subdag_b,finalJob,<ENDLIST>")

    def testNoFailedNodesLine(self):
        header_lines = [
            "# Total number of Nodes: 5",
            "# Nodes premarked DONE: 5",
        ]
        original = list(header_lines)
        result = lssthtc._update_rescue_headers(header_lines)
        self.assertEqual(result, [])
        self.assertEqual(header_lines, original)

    def testEmptyHeader(self):
        result = lssthtc._update_rescue_headers([])
        self.assertEqual(result, [])


class ReadDagStatusTestCase(unittest.TestCase):
    """Test read_dag_status function and read_single_dag_status."""

    def testFileMissing(self):
        with temporaryDirectory() as tmp_dir:
            with self.assertRaisesRegex(FileNotFoundError, "DAGMan node status not found"):
                _ = lssthtc.read_dag_status(tmp_dir)

    def testRegular(self):
        with temporaryDirectory() as tmp_dir:
            submit_dir = os.path.join(tmp_dir, "tiny_problems")
            copytree(f"{TESTDIR}/data/tiny_problems", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            results = lssthtc.read_dag_status(submit_dir)
            truth = {
                "JobProcsHeld": 0,
                "NodesPost": 0,
                "JobProcsIdle": 0,
                "NodesTotal": 6,
                "NodesFailed": 2,
                "NodesDone": 3,
                "NodesQueued": 0,
                "NodesPre": 0,
                "NodesFutile": 1,
                "NodesUnready": 0,
            }
            self.assertEqual(results, results | truth)

    def testSubdags(self):
        """Making sure it gets data from subdag dirs and doesn't
        fail if some subdags haven't started running yet.
        """
        self.maxDiff = None
        with temporaryDirectory() as tmp_dir:
            submit_dir = os.path.join(tmp_dir, "submit")
            copytree(f"{TESTDIR}/data/group_running_1", submit_dir, ignore=ignore_patterns("*~", ".???*"))
            results = lssthtc.read_dag_status(submit_dir)
            truth = {
                "JobProcsHeld": 0,
                "NodesPost": 0,
                "JobProcsIdle": 0,
                "NodesTotal": 34,
                "NodesFailed": 0,
                "NodesDone": 17,
                "NodesQueued": 3,
                "NodesPre": 0,
                "NodesFutile": 0,
                "NodesUnready": 14,
            }
            self.assertEqual(results, results | truth)


class ReadDagInfoTestCase(unittest.TestCase):
    """Test read_dag_info function."""

    def testFileMissing(self):
        with temporaryDirectory() as tmp_dir:
            with self.assertRaisesRegex(FileNotFoundError, "File with DAGMan job information not found in "):
                _ = lssthtc.read_dag_info(tmp_dir)

    def testSuccess(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.info.json", tmp_dir)
            filename, results = lssthtc.read_dag_info(tmp_dir)
            self.assertIn("info.json", str(filename))
            self.assertTrue(pathlib.Path(filename).is_file())

        truth = {
            "test02": {
                "9208.0": {
                    "ClusterId": 9208,
                    "GlobalJobId": "test02#9208.0#1739465078",
                    "bps_wms_service": "lsst.ctrl.bps.htcondor.htcondor_service.HTCondorService",
                    "bps_project": "dev",
                    "bps_payload": "tiny",
                    "bps_operator": "testuser",
                    "bps_wms_workflow": "lsst.ctrl.bps.htcondor.htcondor_service.HTCondorWorkflow",
                    "bps_provisioning_job": "provisioningJob",
                    "bps_run_quanta": "label1:1;label2:1",
                    "bps_campaign": "quick",
                    "bps_runsite": "testpool",
                    "bps_job_summary": "pipetaskInit:1;label1:1;label2:1;finalJob:1",
                    "bps_run": "u_testuser_tiny_20250213T164427Z",
                    "bps_isjob": "True",
                }
            }
        }

        self.assertEqual(results, truth)

    def testPermissionError(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.info.json", tmp_dir)
            with patch("lsst.ctrl.bps.htcondor.lssthtc.open") as mocked_open:
                mocked_open.side_effect = PermissionError
                with self.assertLogs("lsst.ctrl.bps.htcondor", level="DEBUG") as cm:
                    _, results = lssthtc.read_dag_info(tmp_dir)
                self.assertIn("Retrieving DAGMan job information failed:", cm.output[-1])
                self.assertEqual({}, results)


class HtcWriteCondorFileTestCase(unittest.TestCase):
    """Test htc_write_condor_file function."""

    def testSuccess(self):
        with temporaryDirectory() as tmp_dir:
            job_name = "job1"
            filename = pathlib.Path(tmp_dir) / f"label1/{job_name}.sub"
            job = {
                "executable": "$(CTRL_MPEXEC_DIR)/bin/pipetask",
                "arguments": "-a -b 2 -c",
                "request_memory": "2000",
                "environment": "one=1 two=\"2\" three='spacey 'quoted' value'",
                "log": f"{job_name}.log",
            }
            job_attrs = {
                "bps_job_name": job_name,
                "bps_job_label": "label1",
                "bps_job_quanta": "task1:8;task2:8",
            }
            expected = [
                "executable=$(CTRL_MPEXEC_DIR)/bin/pipetask\n",
                'arguments="-a -b 2 -c"\n',
                "request_memory=2000\n",
                "environment=\"one=1 two=\"2\" three='spacey 'quoted' value'\"\n",
                f"output={job_name}.$(Cluster).out\n",
                f"error={job_name}.$(Cluster).out\n",
                f"log={job_name}.log\n",
                f'+bps_job_name = "{job_name}"\n',
                '+bps_job_label = "label1"\n',
                '+bps_job_quanta = "task1:8;task2:8"\n',
                "queue\n",
            ]

            lssthtc.htc_write_condor_file(filename, job_name, job, job_attrs)
            with open(filename, encoding="utf-8") as f:
                actual = f.readlines()

            self.assertEqual(set(actual), set(expected))
            self.assertTrue(filename.exists())
            # Try to make Submit object from file to find any syntax issues
            _ = lssthtc.htc_create_submit_from_file(filename)


class HtcCreateSubmitFromDagTestCase(unittest.TestCase):
    """Test htc_create_submit_from_dag function."""

    @classmethod
    def setUpClass(cls):
        cls.bindir = None
        # htcondor.Submit.from_dag requires condor_dagman executable in path.
        if not which("condor_dagman"):  # pragma: no cover
            cls.bindir = tempfile.TemporaryDirectory()
            fake_dagman_exec = pathlib.Path(cls.bindir.name) / "condor_dagman"
            with open(fake_dagman_exec, "w") as fh:
                print("#!/bin/bash", file=fh)
                print("echo fake_condor_dagman $@", file=fh)
                print("exit 0", file=fh)
            fake_dagman_exec.chmod(fake_dagman_exec.stat().st_mode | stat.S_IEXEC)
            os.environ["PATH"] = f"{os.environ['PATH']}:{cls.bindir.name}"

    @classmethod
    def tearDownClass(cls):
        if cls.bindir:
            cls.bindir.cleanup()

    @patch.dict(os.environ, {"_CONDOR_DAGMAN_MAX_JOBS_IDLE": "42"})
    def testMaxIdleEnvVar(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.dag", tmp_dir)
            dag_filename = pathlib.Path(tmp_dir) / "tiny_success.dag"
            submit = lssthtc.htc_create_submit_from_dag(str(dag_filename), {})
            self.assertIn("-MaxIdle 42", submit["arguments"])

    @patch.dict(os.environ, {"_CONDOR_DAGMAN_MAX_JOBS_IDLE": "42"})
    def testMaxIdleInDAGManConfig(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.dag", tmp_dir)
            dag_filename = pathlib.Path(tmp_dir) / "tiny_success.dag"
            config_filename = pathlib.Path(tmp_dir) / "dagman.conf"
            with open(config_filename, "w") as fh:
                print("DAGMAN_MAX_JOBS_IDLE = 300", file=fh)
            submit = lssthtc.htc_create_submit_from_dag(str(dag_filename), {}, config_filename)
            self.assertIn("-MaxIdle 300", submit["arguments"])

    @patch.dict(os.environ, {"_CONDOR_DAGMAN_MAX_JOBS_IDLE": "42"})
    def testMaxIdleNotInDAGManConfig(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.dag", tmp_dir)
            dag_filename = pathlib.Path(tmp_dir) / "tiny_success.dag"
            config_filename = pathlib.Path(tmp_dir) / "dagman.conf"
            with open(config_filename, "w") as fh:
                print("DAGMAN_MAX_JOBS_SUBMITTED = 300", file=fh)
            submit = lssthtc.htc_create_submit_from_dag(str(dag_filename), {}, config_filename)
            self.assertIn("-MaxIdle 42", submit["arguments"])

    @patch.dict(os.environ, {})
    def testMaxIdleGiven(self):
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.dag", tmp_dir)
            dag_filename = pathlib.Path(tmp_dir) / "tiny_success.dag"
            submit = lssthtc.htc_create_submit_from_dag(str(dag_filename), {"MaxIdle": 37})
            self.assertIn("-MaxIdle 37", submit["arguments"])

    @patch.dict(os.environ)  # restores the variable popped below
    def testMaxJobsIdleParam(self):
        # A value from the user's environment (e.g., forwarded by scons for
        # the live tests) would win over the param being tested.
        os.environ.pop("_CONDOR_DAGMAN_MAX_JOBS_IDLE", None)

        def _fake_params_contains(key):
            if key == "DAGMAN_MAX_JOBS_IDLE":
                return True
            return False  # pragma: no cover

        def _fake_params_get(key):
            if key == "DAGMAN_MAX_JOBS_IDLE":
                return 16
            return "FAKE_VAL"  # pragma: no cover

        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.dag", tmp_dir)
            dag_filename = pathlib.Path(tmp_dir) / "tiny_success.dag"
            with patch("lsst.ctrl.bps.htcondor.lssthtc.param") as mock_param:
                mock_param.__contains__.side_effect = _fake_params_contains
                mock_param.__getitem__.side_effect = _fake_params_get
                submit = lssthtc.htc_create_submit_from_dag(str(dag_filename), {}, None)
                self.assertIn("-MaxIdle 16", submit["arguments"])

    @patch.dict(os.environ)  # restores the variable popped below
    def testNoMaxJobsIdle(self):
        """Note: Since the produced arguments differ depending on
        HTCondor version when no MaxIdle passed to from_dag, not
        checking arguments string here.  Instead just making sure
        lssthtc code doesn't pass MaxIdle value to from_dag.
        """
        # A value from the user's environment would be passed as MaxIdle.
        os.environ.pop("_CONDOR_DAGMAN_MAX_JOBS_IDLE", None)
        with temporaryDirectory() as tmp_dir:
            copy2(f"{TESTDIR}/data/tiny_success/tiny_success.dag", tmp_dir)
            dag_filename = pathlib.Path(tmp_dir) / "tiny_success.dag"
            with patch("lsst.ctrl.bps.htcondor.lssthtc.Submit.from_dag") as submit_mock:
                with patch("lsst.ctrl.bps.htcondor.lssthtc.param") as mock_param:
                    mock_param.__contains__.return_value = False
                    _ = lssthtc.htc_create_submit_from_dag(str(dag_filename), {})
                    submit_mock.assert_called_once_with(str(dag_filename), {})


class HtcDagTestCase(unittest.TestCase):
    """Test for HTCDag class."""

    def setUp(self):
        job = lssthtc.HTCJob(name="test_job")
        job.add_job_cmds(
            {
                "executable": "/usr/bin/echo",
                "arguments": "foo",
                "output": "test_job.$(Cluster).out",
                "error": "test_job.$(Cluster).out",
                "log": "test_job.$(Cluster).log",
            }
        )
        job.subfile = f"{job.name}.sub"

        self.dag = lssthtc.HTCDag(name="test_workflow")
        self.dag.add_job(job)

        self.subfile_expected = [
            "executable=/usr/bin/echo\n",
            'arguments="foo"\n',
            "output=test_job.$(Cluster).out\n",
            "error=test_job.$(Cluster).out\n",
            "log=test_job.$(Cluster).log\n",
            "queue\n",
        ]

    def tearDown(self):
        pass

    def testWriteWithDagConfig(self):
        with temporaryDirectory() as tmp_dir:
            config = BpsConfig(Config(htcondor_config.HTC_DEFAULTS_URI))
            job = self.dag.nodes["test_job"]["data"]
            wms_config_filename = "dagman.conf"
            wms_configurator = dagman_configurator.DagmanConfigurator(config)
            wms_configurator.prepare(wms_config_filename, prefix=tmp_dir)
            wms_configurator.configure(self.dag)
            dagfile_expected = [
                f"CONFIG {wms_config_filename}\n",
                f'JOB {job.name} "{job.subfile}"\n',
                f"NODE_STATUS_FILE {self.dag.name}.node_status\n",
                f'SET_JOB_ATTR bps_wms_config_path= "{wms_config_filename}"\n',
            ]

            self.dag.write(tmp_dir, "", "")

            self.assertIn("submit_path", self.dag.graph)
            self.assertEqual(self.dag.graph["submit_path"], tmp_dir)
            self.assertIn("dag_filename", self.dag.graph)
            self.assertEqual(self.dag.graph["dag_filename"], f"{self.dag.graph['name']}.dag")
            with open(os.path.join(tmp_dir, self.dag.graph["dag_filename"]), encoding="utf-8") as f:
                dagfile_actual = f.readlines()
                self.assertEqual(dagfile_actual, dagfile_expected)
            with open(os.path.join(tmp_dir, job.subfile), encoding="utf-8") as f:
                subfile_actual = f.readlines()
                self.assertEqual(subfile_actual, self.subfile_expected)

    def testWriteWithoutDagConfig(self):
        with temporaryDirectory() as tmp_dir:
            job = self.dag.nodes["test_job"]["data"]
            dagfile_expected = [
                f'JOB {job.name} "{job.subfile}"\n',
                f"NODE_STATUS_FILE {self.dag.name}.node_status\n",
            ]

            self.dag.write(tmp_dir, "", "")

            self.assertIn("submit_path", self.dag.graph)
            self.assertEqual(self.dag.graph["submit_path"], tmp_dir)
            self.assertIn("dag_filename", self.dag.graph)
            self.assertEqual(self.dag.graph["dag_filename"], f"{self.dag.graph['name']}.dag")
            with open(os.path.join(tmp_dir, self.dag.graph["dag_filename"]), encoding="utf-8") as f:
                dagfile_actual = f.readlines()
                self.assertEqual(dagfile_actual, dagfile_expected)
            with open(os.path.join(tmp_dir, job.subfile), encoding="utf-8") as f:
                subfile_actual = f.readlines()
                self.assertEqual(subfile_actual, self.subfile_expected)

    def testWriteLazySubdag(self):
        self.maxDiff = None
        dag, truth_files = make_lazy_dag("test1", True)
        dag.graph["write_dot"] = True
        with temporaryDirectory() as tmp_dir:
            dag.write(tmp_dir, "", "")
            with open(os.path.join(tmp_dir, dag.graph["dag_filename"]), encoding="utf-8") as f:
                dagfile_actual = f.readlines()
                self.assertIn("DOT test1.dot\n", dagfile_actual)

            all_files = []
            for root, _, files in pathlib.Path(tmp_dir).walk():
                relroot = pathlib.Path(root).relative_to(tmp_dir)
                all_files.extend([str(relroot / f) for f in files])
            self.assertEqual(sorted(all_files), sorted(truth_files))

    @staticmethod
    def _make_simple_job(name):
        job = lssthtc.HTCJob(name=name)
        job.add_job_cmds({"executable": "/usr/bin/echo", "arguments": name})
        job.subfile = f"{name}.sub"
        return job

    def testWriteEdgesAndSpecialJobs(self):
        self.maxDiff = None
        dag = lssthtc.HTCDag(name="test_special")
        dag.add_attribs({"bps_run": "myrun"})
        dag.add_job(self._make_simple_job("jobA"))
        dag.add_job(self._make_simple_job("jobB"))
        dag.add_job_relationships(["jobA"], ["jobB"])
        dag.add_final_job(self._make_simple_job("finalJob"))
        dag.add_service_job(self._make_simple_job("svc"))

        dagfile_expected = [
            'JOB jobA "jobA.sub"\n',
            'JOB jobB "jobB.sub"\n',
            "PARENT jobA CHILD jobB\n",
            f"NODE_STATUS_FILE {dag.name}.node_status\n",
            'SET_JOB_ATTR bps_run= "myrun"\n',
            'FINAL finalJob "finalJob.sub"\n',
            'SERVICE svc "svc.sub"\n',
        ]

        with temporaryDirectory() as tmp_dir:
            dag.write(tmp_dir, "", "")
            with open(os.path.join(tmp_dir, dag.graph["dag_filename"]), encoding="utf-8") as f:
                self.assertEqual(f.readlines(), dagfile_expected)
            # Submit files are written for regular and special jobs.
            for subfile in ("jobA.sub", "jobB.sub", "finalJob.sub", "svc.sub"):
                self.assertTrue(os.path.exists(os.path.join(tmp_dir, subfile)))

    def testWriteDagSubdir(self):
        # A non-empty dag_subdir places the .dag file (and DIR clause) under
        # that subdirectory, creating it as needed.
        dag = lssthtc.HTCDag(name="test_subdir")
        dag.add_job(self._make_simple_job("jobA"))

        with temporaryDirectory() as tmp_dir:
            dag.write(tmp_dir, "", "daglevel")
            self.assertEqual(dag.graph["dag_filename"], "daglevel/test_subdir.dag")
            self.assertTrue(os.path.exists(os.path.join(tmp_dir, "daglevel", "test_subdir.dag")))

    def testWriteMissingJobData(self):
        # A node without the "data" key should raise KeyError.
        dag = lssthtc.HTCDag(name="test_baddata")
        dag.add_node("orphan")  # no data=... provided
        with temporaryDirectory() as tmp_dir:
            with self.assertRaises(KeyError):
                dag.write(tmp_dir, "", "")


class WriteDagInfoTestCase(unittest.TestCase):
    """Test for write_dag_info function."""

    def setUp(self):
        self.run = "u_testuser_DM-53494_20260220T001651Z"
        self.data = {
            "mycomputer": {
                "24390.0": {
                    "ClusterId": 24390,
                    "GlobalJobId": "mycomputer#24390.0#1771546612",
                    "bps_run": self.run,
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

    def testWrite(self):
        with temporaryDirectory() as tmp_dir:
            with chdir(tmp_dir):
                path = pathlib.Path(tmp_dir) / "test.info.json"
                filename = lssthtc.write_dag_info(path, self.data)
                self.assertTrue(path.is_file(), f"File not found at {path}")
                self.assertEqual(filename, path)

                read_filename, read_data = lssthtc.read_dag_info(tmp_dir)
                self.assertEqual(read_filename, path)
                self.assertEqual(read_data, self.data)


class CondorSearchTestCase(unittest.TestCase):
    """Test condor_search."""

    def setUp(self):
        self.constraint = "ClusterId == 29169 || DAGManJobId == 29169"
        hist_pattern = r"(CompletionDate >= \d+ || JobFinishedHookDone >= \d+)"
        self.constraint_pattern = f"{self.constraint} && {hist_pattern}"
        self.queue_results = {
            "testmachine": {
                "29169.0": {
                    "ClusterId": 29169,
                    "Cmd": "/path/to/condor_dagman",
                    "GlobalJobId": "testmachine#29169.0#1782598587",
                    "JobStatus": JobStatus.RUNNING,
                },
                "29172.0": {
                    "ClusterId": 29172,
                    "Cmd": "/path/to/pipetask",
                    "GlobalJobId": "testmachine#29172.0#1782598587",
                    "JobStatus": JobStatus.IDLE,
                    "DAGManJobId": 29169,
                    "DAGNodeName": "isr_96908_41",
                },
            }
        }
        self.history_results = {
            "testmachine": {
                "29171.0": {
                    "ClusterId": 29171,
                    "Cmd": "/path/to/pipetask",
                    "GlobalJobId": "testmachine#29171.0#1782598587",
                    "JobStatus": JobStatus.COMPLETED,
                    "DAGManJobId": 29169,
                    "DAGNodeName": "pipetaskInit",
                }
            }
        }

    @patch.object(Collector, "locate")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_q")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_history")
    def testNoParams(self, mock_history, mock_q, mock_locate):
        mock_locate.return_value = LOCATE_SUCCESS
        mock_q.return_value = {}
        mock_history.return_value = {}

        results = lssthtc.condor_search()
        mock_locate.assert_called_once()
        mock_q.assert_called_once_with(constraint="", schedds={"testmachine": ScheddMatch(LOCATE_SUCCESS)})
        mock_history.assert_not_called()
        self.assertEqual(results, {})

    @patch.object(Collector, "locate")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_q")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_history")
    def testSearchParams(self, mock_history, mock_q, mock_locate):
        self.maxDiff = None
        mock_locate.return_value = LOCATE_SUCCESS
        mock_q.return_value = self.queue_results
        mock_history.return_value = self.history_results

        results = lssthtc.condor_search(
            constraint=self.constraint, hist=3, schedds={"testmachine": Schedd(LOCATE_SUCCESS)}
        )
        mock_locate.assert_not_called()
        mock_q.assert_called_once_with(
            constraint=self.constraint, schedds={"testmachine": ScheddMatch(LOCATE_SUCCESS)}
        )
        mock_history.assert_called_once_with(
            ConstraintMatch(self.constraint_pattern), schedds={"testmachine": ScheddMatch(LOCATE_SUCCESS)}
        )
        all_results = {"testmachine": self.queue_results["testmachine"] | self.history_results["testmachine"]}
        self.assertEqual(results, all_results)

    @patch.object(Collector, "locate")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_q")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_history")
    def testSkipHistory(self, mock_history, mock_q, mock_locate):
        mock_locate.return_value = LOCATE_SUCCESS
        mock_q.return_value = self.queue_results
        mock_history.return_value = self.history_results

        results = lssthtc.condor_search(
            constraint=self.constraint,
            hist=3,
            skip_history=True,
            schedds={"testmachine": Schedd(LOCATE_SUCCESS)},
        )
        mock_locate.assert_not_called()
        mock_q.assert_called_once_with(
            constraint=self.constraint, schedds={"testmachine": ScheddMatch(LOCATE_SUCCESS)}
        )
        mock_history.assert_not_called()
        self.assertEqual(results, self.queue_results)

    @patch.object(Collector, "locate")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_q")
    @patch("lsst.ctrl.bps.htcondor.lssthtc.condor_history")
    def testSkipHistoryNoQueue(self, mock_history, mock_q, mock_locate):
        mock_locate.return_value = LOCATE_SUCCESS
        mock_q.return_value = {}
        mock_history.return_value = self.history_results

        results = lssthtc.condor_search(
            constraint=self.constraint,
            hist=3,
            skip_history=True,
            schedds={"testmachine": Schedd(LOCATE_SUCCESS)},
        )
        mock_locate.assert_not_called()
        mock_q.assert_called_once_with(
            constraint=self.constraint, schedds={"testmachine": ScheddMatch(LOCATE_SUCCESS)}
        )
        mock_history.assert_called_once_with(
            ConstraintMatch(self.constraint_pattern), schedds={"testmachine": ScheddMatch(LOCATE_SUCCESS)}
        )
        self.assertEqual(results, self.history_results)


if __name__ == "__main__":
    unittest.main()
