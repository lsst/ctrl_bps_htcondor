User Guide
==========

.. _htc-plugin-overview:

Overview
--------

LSST Batch Processing Service (BPS) allows large-scale workflows to execute in
well-managed fashion, potentially in multiple environments.  The service is
provided by the `ctrl_bps`_ package.  ``ctrl_bps_htcondor`` is a plugin
allowing ``ctrl_bps`` to execute workflows on computational resources managed by
`HTCondor`_.

.. _htc-plugin-preqs:

Prerequisites
-------------

#. `ctrl_bps`_, the package providing BPS.
#. `HTCondor`_ cluster.
#. HTCondor's Python `bindings`__.

.. __: https://htcondor.readthedocs.io/en/latest/apis/python-bindings/index.html

.. _htc-plugin-installing:

Installing the plugin
---------------------

Starting from LSST Stack version ``w_2022_18``, the HTCondor plugin package for
Batch Processing Service, ``ctrl_bps_htcondor``, comes with ``lsst_distrib``.
However, if you'd like to  try out its latest features, you may install a
bleeding edge version similarly to any other LSST package:

.. code-block:: bash

   git clone https://github.com/lsst/ctrl_bps_htcondor
   cd ctrl_bps_htcondor
   setup -k -r .
   scons

.. _htc-plugin-wmsclass:

Specifying the plugin
---------------------

The class providing `HTCondor`_ support for `ctrl_bps`_ is ::

    lsst.ctrl.bps.htcondor.HTCondorService

Inform `ctrl_bps`_ about its location using one of the methods described in its
`documentation`__.

.. __: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/index.html

.. _htc-plugin-defining-submission:

Defining a submission
---------------------

BPS configuration files are YAML files with some reserved keywords and some
special features. See `BPS configuration file`__ for details.

The plugin supports all settings described in `ctrl_bps documentation`__
*except* **preemptible**.

.. Describe any plugin specific aspects of defining a submission below if any.

Job Ordering
^^^^^^^^^^^^

This plugin supports both ordering types of ``group`` and ``noop``.
Job outputs are still underneath the ``jobs`` subdirectory.

If one is looking at HTCondor information directly:

* ``group`` ordering is implemented as subdags so you will see more dagman
  jobs in the queue as well as a new ``subdags`` subdirectory for the
  internal files for running a group.  To enable running other subdags after
  a failure but pruning downstream jobs, another job, name starting with
  ``wms_check_status``, runs after the subdag to check for a failure and trigger
  the pruning.

* ``noop`` ordering is directly implemented as DAGMan NOOP jobs.  These jobs
  do not actually do anything, but provide a mechanism for telling HTCondor
  about more job dependencies without using a large number (all-to-all) of
  dependencies.


Job Environment
^^^^^^^^^^^^^^^

By default, the htcondor jobs copy the environment from the shell in which
``bps submit`` was executed.  To set or override an environment variable via
submission yaml, use an ``environment`` section.  Other yaml values and pre-existing
environment variables can be used.  Some examples:

.. code-block:: YAML

   environment:
     one: 1
     two: "2"
     three: "spacey 'quoted' value"
     MYPATH: "${CTRL_BPS_DIR}/tests"
     DAF_BUTLER_CACHE_DIRECTORY: "/tmp/mgower/daf_cache/{run_number}"

.. note::

   The ``environment`` section has to be at the root level.  There is no
   way to change the environment inside another level (e.g., per site,
   per cluster, per pipeline task)


Overwriting Job Output/Error Files
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When jobs are automatically retried, HTCondor keeps the same job id.
Any existing job's output and error files are overwritten with the new
ones.  This is not always ideal, for example, when successful parts of
the failed job is skipped in the retry.  The ``overwriteJobFiles`` value
(True or False) in the submit yaml controls whether to overwrite job files
on retry.  When not overwriting job files an extra counter corresponding
to the retry number appears in the output and error filenames even for
successful jobs (e.g., cluster1_96908.163.0.err, cluster1_96908.163.1.err,
cluster1_96908.163.2.err).  ``overwriteJobFiles`` defaults to True for
payload jobs, but defaults to False for ``finalJob`` because the retries
for it are always partial.  ``overwriteJobFiles`` can be specified in
``pipetask`` and ``cluster`` sections as well as the ``finalJob`` section
or yaml root.


Glideins
^^^^^^^^

`HTCondor`_ is able to to send jobs to run on a remote compute site, even when
that compute site is running a non-HTCondor system, by sending "pilot jobs", or
**glideins**, to remote batch systems.

Nodes for HTCondor's glideins can be allocated with help of `ctrl_execute`_.
If you want to restrict a run's jobs to particular glideins:

#. Add ``--nodeset <nodeset name>`` to the ``allocateNodes.py`` command.
#. Add ``nodeset: <nodeset name>`` to the BPS configuration file.

The ``nodeset`` name is not case-sensitive, but it cannot contain spaces.  It
will be used in the batch job names, so it is recommended that the name be
short and meaningful.

.. warning::

   If :ref:`bps provisioning <htc-plugin-provisioning>` is turned on, the
   ``nodeset`` will be automatically set to the run timestamp overriding
   any ``nodeset`` value in the submit yaml.


.. __: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#bps-configuration-file
.. __: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#supported-settings

Configuring DAGMan
^^^^^^^^^^^^^^^^^^

`DAGMan`_ is a `HTCondor`_ tool that allows multiple jobs to be organized in
workflows.  It orchestrates the execution of jobs in a workflow to satisfy their
data dependencies. DAGman workflows are described in the DAG description files.

`HTCondor`_ has many settings that affect the operation of `DAGMan`_. Any of
these settings can be managed via the submit YAML by specifying their values
in the ``wmsConfig`` section. For example, including the lines below in your
submit YAML will instruct DAGMan to throttle the number of jobs DAGMan will
submit at once for execution to 256:

.. code-block:: YAML

   wmsConfig:
     DAGMAN_MAX_JOBS_IDLE: 256

A complete list of the supported settings, their descriptions, and default
values can be found `here`__.

.. note::

   Make sure to select the version of the documentation that corresponds to the
   version of the HTCondor you're using.  Supported settings may vary between
   different versions.

When customizing DAGMan's settings, make sure the value you provide has the
appropriate type.  Using incorrect value type will result in an error during
the BPS submission.

The settings are for the entire workflow, so the ``wmsConfig`` section can go
at the root level or inside a ``site`` section, but not inside a ``pipetask``,
``clusterorfinalJob`` section.

If your main workflow contains sub-workflow defined in individual DAG
description files, they will use the same configuration as the main workflow.

Miscellaneous
^^^^^^^^^^^^^

* ``saveHTCdot`` - true/false.  Whether condor_dagman outputs a DOT
  representation of the workflow DAG.

.. __: https://htcondor.readthedocs.io/en/latest/admin-manual/configuration-macros.html#dagman-configuration-file-entries

.. .. _htc-plugin-authenticating:

.. Authenticating
.. --------------

.. Describe any plugin specific aspects of an authentication below if any.

.. _htc-plugin-submit:

Submitting a run
----------------

See `bps submit`_.

.. Describe any plugin specific aspects of a submission below if any.


.. _htc-plugin-status:

Checking status
---------------

See `bps status`_.

The plugin can take either the HTCondor ID (as shown in ``bps report`` or
``condor_q``) or the submit path.

For not-completed workflows, the speed of using the ID can depend on
whether on the same submit machine (i.e., local schedd) or not and how
busy the schedd machines are.  For completed workflows, using the ID
may not work if the HTCondor logs have rolled over between the time of
completion and time of the status command.

.. _htc-plugin-report:

Printing a report
-----------------

See `bps report`_.

.. Describe any plugin specific aspects of checking a submission status below
   if any.

In order to make the summary report (``bps report``) faster, the plugin
uses summary information available with the DAGMan job.  For a running
DAG, this status can lag behind by a few minutes.  Also, DAGMan tracks
deletion of individual jobs as failures (no separate counts for
deleted jobs).  So the summary report flag column will show ``F`` when
there are either failed or deleted jobs.  If getting a detailed report
(``bps report --id <ID>``), the plugin reads detailed job information
from files.  So, the detailed report can distinguish between failed and
deleted jobs, and thus will show ``D`` in the flag column for a running
workflow if there is a deleted job.

Rarely, a detailed report may warn about job submission issues.  For example:

.. code-block:: bash

   Warn: Job submission issues (last: 01/30/25 10:36:57)

A job submission issue could be intermittent or not.  It may cause
problems with the status or counts in the reports.  To get more information
about the submission issue, look in the ``*.dag.dagman.out`` file for
errors, in particular lines containing ``submit attempt failed``.

Occasionally, some jobs are put on hold by HTCondor.  To see the reason why
jobs are being held, use

.. code-block:: bash

   condor_q -hold <ID>    # to see a specific job being held
   condor-q -hold <user>  # to see all held jobs owned by the user

.. _htc-plugin-cancel:

Canceling submitted jobs
------------------------

See `bps cancel`_.

.. Describe any plugin specific aspects of canceling submitted jobs below
   if any.

If jobs are hanging around in the queue with an ``X`` status in the report
displayed by ``bps report``, you can add the following to force delete those
jobs from the queue ::

    --pass-thru "-forcex"

.. _htc-plugin-restart:

Restarting a failed run
-----------------------

See `bps restart`_.

.. Describe any plugin specific aspects of restarting failed jobs below
   if any.

A valid run ID is one of the following:

* job ID, e.g., ``1234.0`` (using just the cluster ID, ``1234``, will also
  work),
* global job ID (e.g.,
  ``sdfrome002.sdf.slac.stanford.edu#165725.0#1699393748``),
* run's submit directory (e.g.,
  ``/sdf/home/m/mxk/lsst/bps/submit/u/mxk/pipelines_check/20230713T135346Z``).

.. note::

   If you don't remember any of the run's ID you may try running

   .. code::

      bps report --username <username> --hist <n>

   where ``<username>`` and ``<n>`` are respectively your user account and the
   number of past days you would like to include in your search.  Keep in mind
   though that availability of the historical records depends on the HTCondor
   configuration and the load of the computational resource in use.
   Consequently, you may still get no results and using the submit directory
   remains your only option.

When execution of a workflow is managed by `HTCondor`_, the BPS is able to
instruct it to automatically retry jobs which failed due to exceeding their
memory allocation with increased memory requirements (see the documentation of
``memoryMultiplier`` option for more details).  However, these increased memory
requirements are not preserved between restarts.  For example, if a job
initially run with 2 GB of memory and failed because of exceeding the limit,
`HTCondor`_ will retry it with 4 GB of memory.  However, if the job and as a
result the entire workflow fails again due to other reasons, the job will ask
for 2 GB of memory during the first execution after the workflow is restarted.

.. _htc-plugin-provisioning:

Provisioning resources automatically
------------------------------------

Computational resources required to execute a workflow may not always be
managed directly by HTCondor and may need to be provisioned first by a
different workload manager, for example, `Slurm`_.  In such a case
**ctrl_bps_htcondor** can be instructed to run a provisioning job alongside of
the workflow which will firstly create and then maintain `glideins`__ necessary
for the execution of the workflow.

This provisioning job is called ``provisioning_job.bash`` and is managed by
HTCondor.  Be careful not to remove it by accident when using ``condor_rm`` or
``kill`` command.  The job is run on a best-effort basis and will not be
automatically restarted once deleted.

To enable automatic provisioning of the resources, add the following settings to
your BPS configuration:

.. code-block:: yaml

   provisionResources: true
   provisioning:
     provisioningMaxWallTime: <value>

where ``<value>`` is the approximate time your workflow needs to complete,
e.g., 3600, 10:00:00.

This will instruct **ctrl_bps_htcondor** to include a service job that will run
alongside the other payload jobs in the workflow that should automatically
create and maintain glideins required for the payload jobs to run.

.. note::

   When using automatic provisioning, the run's jobs will only run on the
   glideins provisioned by bps.  One should not manually run
   ``allocateNodes.py`` in addition to the automatic provisioning.

If you enable automatic provisioning of resources, you will see the status of
the provisioning job in the output of the ``bps report --id <ID>`` command.
Look for the line starting with "Provisioning job status".  For example

.. code-block:: bash
   :emphasize-lines: 8

    X   STATE   %S   ID  OPERATOR PROJECT CAMPAIGN PAYLOAD                  RUN
   --- ------- --- ----- -------- ------- -------- ------- ---------------------------------------
       RUNNING   0   1.0     jdoe     dev    quick  pcheck u_jdoe_pipelines_check_20240924T201447Z


   Path: /home/jdoe/submit/u/jdoe/pipelines_check/20240924T201447Z
   Global job id: node001#1.0#1727208891
   Provisioning job status: RUNNING


                     UNKNOWN MISFIT UNREADY READY PENDING RUNNING DELETED HELD SUCCEEDED FAILED PRUNED EXPECTED
   ----------------- ------- ------ ------- ----- ------- ------- ------- ---- --------- ------ ------ --------
   TOTAL                   0      0       4     0       1       0       0    0         0      0      0        5
   ----------------- ------- ------ ------- ----- ------- ------- ------- ---- --------- ------ ------ --------
   pipetaskInit            0      0       0     0       1       0       0    0         0      0      0        1
   isr                     0      0       1     0       0       0       0    0         0      0      0        1
   characterizeImage       0      0       1     0       0       0       0    0         0      0      0        1
   calibrate               0      0       1     0       0       0       0    0         0      0      0        1
   finalJob                0      0       1     0       0       0       0    0         0      0      0        1

If the provisioning job status is UNREADY, check the end of the report to see
if there is a warning about submission issues.  There may be a temporary problem.
Check the ``*.dag.dagman.out`` in run submit directory for errors, in
particular for ``ERROR: submit attempt failed``.

If the provisioning job status is HELD, the hold reason will appear in parentheses.

The service job managing the glideins will be automatically canceled once the
workflow is completed.  However, the existing glideins will be left for
HTCondor to shut them down once they remain inactive for the period specified
by ``provisioningMaxIdleTime`` (default value: 15 min., see below) or maximum
wall time is reached.

The provisioning job is expected to run as long as the workflow.  If the job
dies, the job status will be ``FAILED``.  If the job just completed successfully,
the job status will be ``SUCCEEDED`` with a message saying it ended early (which
may or may not cause a problem since existing glideins could remain running).
To get more information about either of these cases, check the job output
and error files in the ``jobs/provisioningJob`` subdirectory.


If the automatic provisioning of the resources is enabled, the script that the
service job is supposed to run in order to provide the required resources *must
be* defined by the ``provisioningScript`` setting in the ``provisioning``
section of your BPS configuration file.  By default, **ctrl_bps_htcondor** will
use ``allocateNodes.py`` from `ctrl_execute`_ package with the following
settings:

.. code-block:: yaml

    provisioning:
      provisioningNodeCount: 10
      provisioningMaxIdleTime: 900
      provisioningCheckInterval: 600
      provisioningMaxConsecutiveFailures: 10
      provisioningShutdownAllowanceSeconds: 20
      provisioningQueue: "milano"
      provisioningAccountingUser: "rubin:developers"
      provisioningExtraOptions: ""
      provisioningPlatform: "s3df"
      provisioningScript: |
        #!/bin/bash
        set -x

        allocating=1
        failures=0
        max_failures='{provisioningMaxConsecutiveFailures}'

        allocate=("${CTRL_EXECUTE_DIR}/bin/allocateNodes.py" \
          --account '{provisioningAccountingUser}' \
          --auto \
          --node-count '{provisioningNodeCount}' \
          --maximum-wall-clock '{provisioningMaxWallTime}' \
          --glidein-shutdown '{provisioningMaxIdleTime}' \
          --queue '{provisioningQueue}' \
          --nodeset '{nodeset}' \
          {provisioningExtraOptions} \
          '{provisioningPlatform}')

        trap 'allocating=0; test -n "$bgpid" && kill -SIGTERM "$bgpid";' SIGTERM

        echo "$(date -u): starting provisioningJob"
        while (( allocating )); do
          if "${allocate[@]}"; then
            failures=0
          else
            echo "$(date -u): allocatedNodes failed" >&2
            failures=$((failures + 1))
          fi
          if [[ $failures -ge $max_failures ]]; then
            echo "$(date -u): Too many consecutive allocateNodes failures, exiting" >&2
            exit 1
          fi
          sleep {provisioningCheckInterval} &
          bgpid=$!
          wait $bgpid || :
        done
        echo "$(date -u): Shutting down provisioningJob..."
        sleep '{provisioningShutdownAllowanceSeconds}'
        echo "$(date -u): Running FINAL provisioner"
        "${allocate[@]}"
        exit 0

``allocateNodes.py`` requires a small configuration file located in the user's
directory to work. With automatic provisioning enabled **ctrl_bps_htcondor**
will create a new file if it does not exist at the location defined by
``provisioningScriptConfigPath`` using the template defined by
``provisioningScriptConfig`` settings in the ``provisioning`` section:

.. code-block:: yaml

   provisioning:
     provisioningScriptConfig: |
       config.platform["{provisioningPlatform}"].user.name="${USER}"
       config.platform["{provisioningPlatform}"].user.home="${HOME}"
     provisioningScriptConfigPath: "${HOME}/.lsst/condor-info.py"

If you're using a custom provisioning script that does not require any
external configuration, set ``provisioningScriptConfig`` to an empty string.

If the file already exists, it will be used as is (BPS will not update it with
config settings). If you wish BPS to overwrite the file with the
``provisioningScriptConfig`` values, you need to manually remove or rename the
existing file.

.. note::

   ``${CTRL_BPS_HTCONDOR_DIR}/python/lsst/ctrl/bps/htcondor/etc/htcondor_defaults.yaml``
   contains default values used by every bps submission when using
   ``ctrl_bps_htcondor`` plugin that are automatically included in your
   submission configuration.

.. __: https://htcondor.readthedocs.io/en/latest/codes-other-values/glossary.html#term-Glidein

.. _htc-plugin-telemetry:

Collecting telemetry data
-------------------------

The plugin can send the log messages of the payload jobs in your workflow to
a log aggregation system such as `Grafana Loki`_ using a log collector.  The
plugin does not depend on any particular log collector; it uses `Fluent
Bit`_ by default and in the examples below, but you can use any other (see
`Using a different log collector`_).

In this section, a *payload job* is a job of your workflow, i.e., the
command running a part of your pipeline, which writes the log messages.
An *HTCondor job* is the job HTCondor runs on an execution machine to run
a payload job.  The messages from a payload job are sent once its HTCondor
job finishes, i.e., not in real time.  The log collector runs on the machine
you submitted the workflow from, not on the machines executing the HTCondor
jobs, so you don't need to make it available there.

To collect telemetry data, follow the steps below.

#. Make sure the log collector is installed on the machine you submit the
   workflow from.

#. Make the payload jobs write their log messages to a file in JSON format.
   To do so, add ``--log-file payload-log.json`` to the value of
   ``defaultPreCmdOpts`` in your submit YAML.  For example:

   .. code-block:: YAML

      defaultPreCmdOpts: "--log-level=VERBOSE --no-log-tty --log-file payload-log.json"

   Here, ``--no-log-tty`` stops the messages from also being written to the
   terminal, i.e., to the standard output and error files of the HTCondor
   job, so they are only written to the JSON log file.  Keep any other
   options you are already using.  Note that:

   * The file name must end with ``.json``, otherwise the messages will not
     be written in JSON format.
   * It must be a plain file name, not a path.
   * It must match the value of ``telemetryLogFile`` (``payload-log.json`` by
     default, see below).
   * If your submit YAML sets any of the command-specific options (e.g.,
     ``runPreCmdOpts``) without referring to ``{defaultPreCmdOpts}``, add the
     option there as well.

   This step is your responsibility; the plugin does not modify the commands
   run by the payload jobs.  If a payload job does not write the file,
   nothing is sent for it.

#. Add the ``telemetry`` section to your submit YAML.  Its presence enables
   collecting telemetry data.  It must define ``telemetryCommand``, the
   command running the log collector.  It is **required**; there is no
   default value.  BPS runs the command for every payload job once its
   HTCondor job finishes.  The command runs from the submit directory, with
   the absolute path to the log file of the payload job (which HTCondor
   transfers back to the submit directory) in the ``BPS_TLM_LOG`` environment
   variable.  BPS checks that the command exists when you submit the
   workflow.

   How you configure the log collector depends on whether it needs
   a configuration file:

   * If it needs one, set ``telemetryConfigFile`` to the name of the file
     and refer to it in the command as ``{telemetryConfigFile}``.  When you
     submit the workflow, BPS writes the configuration, i.e., the value of
     ``telemetryConfig``, to this file in the submit directory.  For example:

     .. code-block:: YAML

        telemetry:
          telemetryConfigFile: fluent-bit.yaml
          telemetryCommand: /opt/fluent-bit/bin/fluent-bit -c {telemetryConfigFile}

     Unless you set ``telemetryConfig`` yourself, BPS uses its default value
     (see below): a Fluent Bit configuration sending the messages to
     a Grafana Loki instance running on the machine you submit the workflow
     from (``localhost:3100``, without TLS and authentication) and adding
     them to the log stream with the label ``job=bps``.

   * If it doesn't need one, e.g., when you configure it entirely with
     command-line options, leave ``telemetryConfigFile`` unset.  BPS then
     writes no configuration file and ignores ``telemetryConfig``.  For
     example, to send the messages to the same Loki instance as above
     with Fluent Bit configured on the command line:

     .. code-block:: YAML

        telemetry:
          telemetryCommand: >-
            /opt/fluent-bit/bin/fluent-bit
            -R /etc/fluent-bit/parsers.conf
            -i tail -p path=${BPS_TLM_LOG} -p parser=json
            -p read_from_head=true -p exit_on_eof=true
            -o loki -p host=localhost -p port=3100 -p labels=job=bps

     Here, ``-R`` loads the parser definitions which come with Fluent Bit so
     the ``json`` parser can turn each line of the log file into a record.
     Unlike the default value of ``telemetryConfig``, this parser does not
     take the time of a record from its ``asctime`` field, so the record gets
     the time it was read instead.  Fluent Bit expands ``${BPS_TLM_LOG}``
     itself; see `Using a different log collector`_ for other log
     collectors.

#. If you let BPS write the configuration file and want to send the messages
   elsewhere, copy the default value of ``telemetryConfig`` to the
   ``telemetry`` section and replace its ``pipeline.outputs`` section.  For
   example, to send the messages to a remote Loki instance:

   .. code-block:: YAML

      telemetry:
        telemetryConfigFile: fluent-bit.yaml
        telemetryCommand: /opt/fluent-bit/bin/fluent-bit -c {telemetryConfigFile}
        telemetryConfig: |
          # The default value of telemetryConfig (see below), without
          # its outputs, goes here.
          ...
            outputs:
              - name: loki
                match: "*"
                host: loki.example.org
                port: 443
                tls: on
                http_user: ${LOKI_USER}
                http_passwd: ${LOKI_PASSWORD}
                labels: job=bps
                line_format: json

   If the Loki instance is multi-tenant, also set ``tenant_id``.

The default value of ``telemetryConfig`` is:

.. literalinclude:: ../../python/lsst/ctrl/bps/htcondor/etc/htcondor_defaults.yaml
   :language: YAML
   :start-after: telemetryConfig: |
   :end-before: # End of telemetryConfig.
   :dedent: 2

The messages are sent as they are: every line of the log file becomes
a log line in Loki, i.e., the same JSON object as in the file.  The time of
a log line is taken from its ``asctime`` field.  All messages go to the
same log stream, with the label ``job=bps``.  Here, ``job`` is only a label
name commonly used in Loki; it is not related to the payload jobs or the
HTCondor jobs.  Use Loki's ``json`` parser in your queries to filter the
messages by their fields, e.g.:

.. code-block::

   {job="bps"} | json | levelname="WARNING"

You can add more labels to the stream, but keep their values few, e.g., do
not use a label for the run name or the name of a payload job.  Loki
indexes every distinct set of labels as a separate stream, so labels with
many values make it slower.

.. warning::

   Fluent Bit accepts a configuration without any outputs, but then it
   silently discards all messages.  Its dry run does not detect that, so make
   sure your configuration has the outputs.

Besides changing the outputs, you can modify the configuration in other ways
(e.g., to add filters) as long as it meets the requirements listed in
`Using a different log collector`_.

.. note::

   Environment variables (``${VAR}``) in the telemetry settings are left for
   the log collector (or the shell running the command) to expand when it
   runs, using the environment you submitted the workflow from.  Use them for
   credentials so they are not written to the submit directory.  BPS variables
   (``{var}``), on the other hand, are replaced when you submit the workflow.
   Hence, avoid using braces for other purposes in ``telemetryConfig`` (e.g.,
   the flow style mappings of YAML, ``{key: value}``).

Other settings you may find useful:

* ``telemetryCheckCommand``: the command checking the log collector
  configuration when you submit the workflow.  Like ``telemetryCommand``, it
  runs from the submit directory, with ``BPS_TLM_LOG`` pointing to an empty
  file.  If it fails, BPS stops the submission and shows its output.  Defaults
  to ``{telemetryCommand} --dry-run``, i.e., a dry run of Fluent Bit.  Set it
  to ``""`` to skip the check.
* ``telemetryConfigFile``: the name of the file in the submit directory the
  log collector configuration (``telemetryConfig``) is written to.  It must
  be a plain file name, not a path, different from ``telemetryLogFile`` and
  ``telemetry_settings.sh`` (a file BPS writes for the POST script).  Not set
  by default, i.e., no configuration file is written and ``telemetryConfig``
  is ignored (e.g., for a log collector configured on the command line).
* ``telemetryLogFile``: the name of the file the payload jobs write their
  log messages to.  Defaults to ``payload-log.json``.
* ``telemetryTimeout``: the time limit (in seconds) for sending the messages
  from a single payload job.  Defaults to 300.

You can put them either in the ``telemetry`` section or at the root level of
your submit YAML.

The messages from a payload job are sent by a DAGMan POST script which runs
after its HTCondor job finishes.  To limit the load on the submit machine,
the plugin sets the maximum number of POST scripts DAGMan runs at the same
time to 10.  You can change this limit with the
``DAGMAN_MAX_POST_SCRIPTS`` setting in the ``wmsConfig`` section (see
`Configuring DAGMan`_).

Sending the messages does not affect the outcome of the HTCondor jobs.  If
it fails or takes too long, the HTCondor job still succeeds or fails as it
would without collecting telemetry data.  The output of the log collector is
saved in ``<job name>.telemetry.out`` in the directory of the HTCondor job in
the submit directory, next to the log file of the payload job
(``<job name>.payload-log.json``), where ``<job name>`` is the name of the
HTCondor job.

If an HTCondor job is retried, the messages from each attempt are sent.  The
messages from the HTCondor jobs which were running when the workflow was
canceled are not sent.

Using a different log collector
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To use a log collector other than Fluent Bit, set ``telemetryCommand`` and
``telemetryCheckCommand`` accordingly.  If the log collector needs
a configuration file, provide the configuration in ``telemetryConfig`` and
set ``telemetryConfigFile``; otherwise, leave ``telemetryConfigFile``
unset.  The default ``telemetryCheckCommand`` works
only for Fluent Bit; replace it with a command checking the configuration of
your log collector or set it to ``""`` to skip the check.  For every
payload job, BPS runs ``telemetryCommand`` once its HTCondor job finishes:

* from the submit directory, where the configuration (``telemetryConfig``)
  was written to the file named ``telemetryConfigFile`` (if set),
* with the absolute path to the log file of the payload job in the
  ``BPS_TLM_LOG`` environment variable.

The command is not run by a shell, so ``${BPS_TLM_LOG}`` on the command line
is passed to the log collector as is.  If your log collector does not expand
environment variables in its command-line options (as Fluent Bit does), run
it with a shell, e.g., ``sh -c 'collector --input "$BPS_TLM_LOG"'``.

The log collector must:

* read the log file given by ``BPS_TLM_LOG``,
* exit once it has sent all messages from the file (e.g., for Fluent Bit's
  ``tail`` input, set ``read_from_head`` and ``exit_on_eof`` to ``true``).
  Otherwise, it is stopped after ``telemetryTimeout`` seconds and the
  messages may be lost.

A non-zero exit code of the command is reported as a warning in
``<job name>.telemetry.out``.

.. _htc-plugin-releasing:

Releasing held jobs
-------------------

Occasionally, when HTCondor encounters issues during a job's execution it
places the job in the hold state. You can see what jobs you submitted are being
currently held and why by using the command:

.. code-block::

   condor_q -held

If any of your jobs are being held, it will display something similar to::

    -- Schedd: sdfrome002.sdf.slac.stanford.edu : <172.24.33.226:21305?... @ 10/02/24 10:59:41
    ID           OWNER  HELD_SINCE  HOLD_REASON
    5485584.0    jdoe   9/23 11:04  Error from slot_jdoe_8693_1_1@sdfrome051.sdf.slac.stanford.edu: Failed to execute '/sdf/group/rubin/sw/conda/envs/lsst-scipipe-8.0.0/share/eups/Linux64/ctrl_mpexec/g1ce94f1343+74d41caebd/bin/pipetask' with arguments --long-log --log-level=VERBOSE run-qbb /repo/ops-rehearsal-3-prep /sdf/home/j/jdoe/u/pipelines/submit/u/jdoe/DM-43059/step3/20240301T190055Z/u_jdoe_step3_20240301T190055Z.qgraph --qgraph-node-id 6b5daf05-10fc-462e-82e0-cc618be83a12: (errno=2: 'No such file or directory')
    5471792.0    jdoe   7/10 08:27  File '/sdf/group/rubin/sw/conda/envs/lsst-scipipe-8.0.0/bin/condor_dagman' is missing or not executable
    7636239.0    jdoe   3/20 01:32  Job raised a signal 11. Handling signal as if job has gone over memory limit.
    5497548.0    jdoe   3/6  00:14  Job raised a signal 9. Handling signal as if job has gone over memory limit.
    12863358.0   jdoe   6/27 11:05  Error from slot_jdoe_32400_1_1@sdfrome009.sdf.slac.stanford.edu: Failed to open '/sdf/data/rubin/shared/jdoe/simulation/output/output.0' as standard output: No such file or directory (errno 2)
    20590593.0   jdoe   6/23 13:03  Transfer output files failure at the execution point while sending files to access point sdfrome001. Details: reading from file /lscratch/jdoe/execute/dir_1460253/_condor_stdout: (errno 2) No such file or directory
    12033406.0   jdoe   5/13 10:48  Cannot access initial working directory /sdf/data/rubin/user/jdoe/repo-main-logs/submit/u/jdoe/20240311T231829Z: No such file or directory

.. note::

   If you would like to display held jobs that were submitted for execution
   by other users, use ``condor_q -held <username>`` instead where
   ``<username>`` is the user account which held jobs you would like to check.
   See `condor_q`_ man page for other supported options.

The job that is in the hold state can be released from it with
`condor_release`_ providing the issue that made HTCondor put it in this state
has been resolved. For example, if your job with ID 1234.0 was placed in the
hold state because during the execution it exceeded 2048 MiB you requested for
it during the submission, you can double the amount of memory it should request with

.. code-block::

   condor_qedit 1234.0 RequestMemory=4096

and than release it from the hold state with

.. code-block::

   condor_release 1234.0

When the job is released from the hold state HTCondor puts the job into the
IDLE state and will rerun the job using the exact same command and environment
as before.

.. note::

   Placing jobs in the hold state due to missing files or directories usually
   happens when the gliedins expire or there are some filesystem issues.  After
   creating new glideins with ``allocateNodes.py`` (see
   :ref:`htc-plugin-provisioning` for future submissions) or the filesystem
   issues have been resolved typically it should be safe to release the jobs
   from the hold state.

If multiple jobs were placed by HTCondor in the hold state and you only want to
deal with a subset of currently held jobs, use ``-constraint <expression>``
option that both `condor_qedit`_ and `condor_release`_ support where
``<expression>`` can be an arbitrarily complex `HTCondor ClassAd`__ expression.
For example

.. code-block::

   condor_qedit -constraint "JobStatus == 5 && HoldReasonCode == 3 && HoldReasonSubCode == 34" RequestMemory=4096
   condor_release -constraint "JobStatus == 5 && HoldReasonCode == 3 && HoldReasonSubCode == 34"

will only affect jobs that were placed in the hold state (``JobStatus`` is 5)
for a specific reason, here, the memory usage exceeded memory limits
(``HoldReasonCode`` is 3 *and* ``HoldReasonSubCode`` is 34).

.. __: https://htcondor.readthedocs.io/en/latest/classads/index.html

.. note::

   By default, BPS will automatically retry jobs that failed due to the out of
   memory error (see `Automatic memory scaling`_ section in **ctrl_bps**
   documentation for more information regarding this topic) and the issues
   illustrated by the above examples should only occur if automatic memory
   scalling was explicitly disabled in the submit YAML file.


Automatic Releasing of Held Jobs
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Many times releasing the jobs to just try again is successful because the
system issues are transient.

``releaseExpr`` can be set in the submit yaml to add automatic release
conditions.  Like other BPS config values, this can be set globally or
set for a specific cluster or pipetask.  The number of retries is still
limited by the ``numberOfRetries``.  All held jobs count towards this
limit no matter what the reason.  The plugin prohibits the automatic
release of jobs held by user.

Example expressions:

* ``releaseExpr: "True"`` - will always release held job unless held by user.
* ``releaseExpr: "HoldReasonCode =?= 7"`` - release jobs where the standard
  output file for the job could not be opened.

For more information about expressions, see HTCondor documentation:

* HTCondor `ClassAd expressions`_
* list of `HoldReasonCodes`_

.. warning::

   System problems should still be tracked and reported.  All of the
   hold reasons for a single completed run can be found via ``grep -A
   2 held <submit dir>/*.nodes.log``.


.. _htc_submit_as_batch:

Submit Stages as Batch Jobs
---------------------------

When BPS uses batch jobs for submission, HTC handles them much the same
way it handles payload jobs.  There will be a ``jobs`` subdir for each of
them which will contain the standard output/error and HTCondor job log.
If you have to provision resources for the payload jobs, these new jobs
will also need resources provisioned.

Noticable differences in the HTCondor-level details include a second
``*.dag`` file in the submit directory and a second ``condor_dagman``
job in the queue.  This is sub-DAG handles the payload workflow and
isn't created until the ``preparePayloadWorkflow`` job executes.

.. _htc-plugin-troubleshooting:

Troubleshooting
---------------

Where is stdout/stderr from pipeline tasks?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For now, stdout/stderr can be found in files in the run submit directory
after the job is done.  Python logging goes to stderr so the majority
of the pipetask output will be in the \*.err file.  One exception is
``finalJob`` which does print some information to stdout (\*.out file)

While the job is running, the owner of the job can use ``condor_tail``
command to peek at the stdout/stderr of a job.  ``bps`` uses the ID for
the entire workflow.  But for the HTCondor command ``condor_tail``
you will need the ID for the individual job.  Run the following command
and look for the ID for the job (undefined's are normal and normally
correspond to the DAGMan jobs).

.. code-block::

   condor_q -run -nobatch -af:hj bps_job_name bps_run

Once you have the HTCondor ID for the particular job you want to peek
at the output, run this command:

.. code-block::

   condor_tail -stderr -f <ID>

If you want to instead see the stdout, leave off the ``-stderr``.
If you need to see more of the contents specify ``-maxbytes <numbytes>``
(defaults to 1024 bytes).

I need to look around on the compute node where my job is running.
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

If using glideins, you might be able to just ``ssh`` to the compute
node from the submit node.  First, need to find out on which node the
job is running.

.. code-block::

   condor_q -run -nobatch -af:hj RemoteHost bps_job_name bps_run

Alternatively, HTCondor has the command ``condor_ssh_to_job`` where you
just need the job ID.  This is not the workflow ID (the ID that ``bps``
commands use), but an individual job ID.  The command above also prints
the job IDs.


Why did my submission fail?
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Check the ``*.dag.dagman.out`` in run submit directory for errors, in
particular for ``ERROR: submit attempt failed``.

I enabled automatic provisioning, but my jobs still sit idle in the queue!
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The service node responsible for executing the provisioning script runs on a
best-effort basis.  If this node fails to submit correctly or crashes during
the workflow execution, this will not register as an error and the workflow
will continue normally until the existing gliedins expire.  As a result,
payload jobs may get stuck in the job queue if the glideins were not created
or expired before the execution of the workflow could be completed.

Firstly, use ``bps report --id <run ID>`` to display the run report and look
for the line

.. code-block::

   Provisioning job status: <status>

If the ``<status>`` is different from RUNNING, it means that the automatic
provisioning is not working.  In such a case, create `glideins manually`__ to
complete your run.

.. __: https://developer.lsst.io/usdf/batch.html#ctrl-bps-htcondor

.. _DAGMan: https://htcondor.readthedocs.io/en/latest/automated-workflows/index.html#dagman-workflows
.. _HTCondor: https://htcondor.readthedocs.io/en/latest/
.. _Slurm: https://slurm.schedmd.com/overview.html
.. _bps cancel: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#canceling-submitted-jobs
.. _bps status: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#checking-status
.. _bps report: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#printing-a-report
.. _bps restart: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#restarting-a-failed-run
.. _bps submit: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#submitting-a-run
.. _ctrl_bps: https://github.com/lsst/ctrl_bps
.. _ctrl_execute: https://github.com/lsst/ctrl_execute
.. _Fluent Bit: https://docs.fluentbit.io/
.. _Grafana Loki: https://grafana.com/docs/loki/latest/
.. _condor_q: https://htcondor.readthedocs.io/en/latest/man-pages/condor_q.html
.. _condor_qedit: https://htcondor.readthedocs.io/en/latest/man-pages/condor_qedit.html
.. _condor_release: https://htcondor.readthedocs.io/en/latest/man-pages/condor_release.html
.. _condor_rm: https://htcondor.readthedocs.io/en/latest/man-pages/condor_rm.html
.. _lsst_distrib: https://github.com/lsst/lsst_distrib.git
.. _Automatic memory scaling: https://pipelines.lsst.io/v/weekly/modules/lsst.ctrl.bps/quickstart.html#automatic-memory-scaling
.. _HoldReasonCodes: https://htcondor.readthedocs.io/en/latest/classad-attributes/job-classad-attributes.html#HoldReasonCode
.. _ClassAd expressions: https://htcondor.readthedocs.io/en/latest/classads/classad-mechanism.html#classad-evaluation-semantics
