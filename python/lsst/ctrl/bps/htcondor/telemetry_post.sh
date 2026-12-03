#!/bin/bash

# DAGMan POST script sending the records from a payload log to the telemetry
# backend(s) with a log collector (e.g. Fluent Bit).
#
# Args: SUBMIT_DIR JOB RETURN [-- SCRIPT [ARGS...]]
#
#   SUBMIT_DIR  submit directory (with the log collector configuration)
#   JOB         name of the job
#   RETURN      DAGMan's $RETURN
#   SCRIPT      another POST script (and its arguments) to run afterwards
#
# The settings (the log collector command, the name of the payload log, and
# the time limit) are read from telemetry_settings.sh in the submit
# directory. The payload log of the job is <JOB>.<telemetry_log_file> in the
# job's directory, i.e., the current directory.
#
# The log collector command runs from the submit directory, with the absolute
# path to the payload log in the BPS_TLM_LOG environment variable.
#
# The script never changes the outcome of the node: it exits with the exit
# code of the job or, if another POST script was given, replaces itself with
# that script.

submit_dir=$1
job=$2
ret=$3
shift 3

{
   echo "telemetry post args = $submit_dir $job $ret"
   if source "$submit_dir/telemetry_settings.sh"; then
      log=$job.$telemetry_log_file
      if [[ -s $log ]]; then
         (
            export BPS_TLM_LOG=$PWD/$log
            cd "$submit_dir" &&
            timeout "$telemetry_timeout" "${telemetry_command[@]}"
         )
         status=$?
         if [[ $status -ne 0 ]]; then
            echo "WARNING: sending telemetry data failed (exit code: $status)"
         fi
      else
         echo "Payload log '$log' is missing or empty; nothing to send"
      fi
   else
      echo "WARNING: cannot read the telemetry settings; nothing to send"
   fi
} >> "$job.telemetry.out" 2>&1

if [[ $1 == "--" ]]; then
   shift
   exec "$@"
fi

# $RETURN is negative if the job did not end normally (e.g. it was removed).
# Use a code outside the range of the usual exit codes to make the node fail
# without triggering exit-code-based rules (e.g. RETRY ... UNLESS-EXIT).
if [[ $ret -lt 0 || $ret -gt 255 ]]; then
   exit 255
fi
exit "$ret"
