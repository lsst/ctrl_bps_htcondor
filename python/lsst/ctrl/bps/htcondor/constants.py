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

"""Symbolic constants."""

__all__ = [
    "BPS_EXIT_HOLD_CODE",
    "BPS_EXIT_HOLD_SUBCODE",
    "HTC_DISK_HOLD_SUBCODE",
    "HTC_JOB_OUT_OF_RESOURCES",
    "HTC_MEMORY_HOLD_SUBCODES",
]


HTC_JOB_OUT_OF_RESOURCES = 34
"""HoldReasonCode HTCondor uses when a job exceeds a resource it requested
(JobOutOfResources).
"""

HTC_MEMORY_HOLD_SUBCODES = (0, 102)
"""HoldReasonSubCodes HTCondor uses with `HTC_JOB_OUT_OF_RESOURCES` when a job
exceeds its memory. Newer HTCondor releases changed it from 0 to 102 to tell
memory (102) and disk (104) apart; 0 is kept for older pools. Disk holds are
deliberately not included: more memory doesn't help them.
"""

HTC_DISK_HOLD_SUBCODE = 104
"""HoldReasonSubCode HTCondor uses with `HTC_JOB_OUT_OF_RESOURCES` when a job
exceeds its disk, on the HTCondor releases that use 102 for memory (see
`HTC_MEMORY_HOLD_SUBCODES`). Such holds are not released automatically.
"""

BPS_EXIT_HOLD_CODE = 3
"""HoldReasonCode of the plugin's own ``on_exit_hold`` (job killed by a signal
or exited > 128, treated as out of memory).
"""

BPS_EXIT_HOLD_SUBCODE = 34
"""HoldReasonSubCode of the plugin's own ``on_exit_hold``.
"""
