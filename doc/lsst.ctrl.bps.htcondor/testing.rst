.. _htc-plugin-testing:

Testing
=======

``ctrl_bps_htcondor`` has two kinds of tests:

* **Unit tests**, which mock every call to HTCondor and run anywhere.
* **Live tests** (``tests/test_live_htcondor.py``), which submit small
  workflows to a real HTCondor pool and check what actually happened. They
  are off unless you turn them on.

.. _htc-plugin-testing-unit:

Unit tests
----------

From the top of the package, with the package set up (``setup -k -r .``),
``scons`` builds the package, runs the whole test suite and runs the linter:

.. code-block:: bash

   scons -j 4

The live tests are skipped unless you turn them on (see below). While
working on the code, ``pytest -n 4 tests`` runs the tests alone, faster.

.. _htc-plugin-testing-live:

Live tests
----------

The live tests submit workflows through ``HTCondorService``, just as
``bps submit`` does, and check the results against what the jobs themselves
recorded. Every job runs a small shell script that writes its start, end
and attempt number to an events file, so the tests don't depend on
``bps report`` alone. The tests are in ``tests/test_live_htcondor.py``;
``pytest --collect-only tests/test_live_htcondor.py`` lists them.

Requirements
^^^^^^^^^^^^

The live tests are meant for a personal HTCondor pool, where the schedd and
the execute slots are on one machine. On a shared pool, jobs can wait longer
for a slot than the tests' timeouts allow, so tests may fail without anything
being wrong with the plugin. On pools of glideins started with
``allocateNodes.py`` (e.g., on a Slurm cluster), expect the memory
enforcement tests to fail: glideins don't currently run jobs in cgroups, so
HTCondor doesn't hold jobs that use too much memory.

The live tests have been run with HTCondor 24.0 and 25.0 clients against
Linux pools running the HTCondor 24.0 and 25.0 stable series. Other
versions and operating systems may work but haven't been tested.

* An HTCondor schedd you can submit to. The tests find it the same way
  ``bps submit`` does (``CONDOR_CONFIG``), and your own HTCondor settings
  apply to them as they do to ``bps submit``: ``~/.condor/user_config`` and
  any ``_CONDOR_*`` environment variables (``scons`` forwards these when the
  live tests are on). Settings that throttle DAGMan or the pool (e.g.,
  ``_CONDOR_DAGMAN_MAX_JOBS_SUBMITTED``) can make the live tests slow or time
  out. If no schedd answers, the live tests are skipped, and the end of the
  test output says why (with ``scons``, in
  ``tests/.tests/pytest-ctrl_bps_htcondor.xml.out``; every test's skip reason
  is also in ``tests/.tests/pytest-ctrl_bps_htcondor.xml``).
* HTCondor clients that work with that pool. The DAGs run with the
  ``condor_dagman`` of the HTCondor installation whose Python bindings the
  tests use (e.g., the stack's), not the pool's. If every DAG stops within
  seconds and its ``*.dag.dagman.out`` ends with an ``ERROR`` line, compare
  the DAGMan version at the top of that file with the pool's; with a pool
  newer than the clients, use the pool's own HTCondor installation for the
  clients instead.
* A directory for the runs on a file system shared by the submitting machine
  and every execute node. The tests run with ``bpsUseShared: True``, and
  their jobs write what they did directly into the run directory, including
  a counter that has to survive retries on other nodes. Runs without a
  shared file system are not covered by these tests. The default directory
  is ``tests/.live_runs/`` in the package (ignored by git), which is fine
  when the pool runs on the same machine or the package is on a shared file
  system. Otherwise set ``CTRL_BPS_HTCONDOR_LIVE_TMPDIR`` to a shared
  directory. It must not be under ``/tmp``: DAGMan refuses to run a DAG
  whose node log is there, so the live tests stop at once if it is.
* For some of the tests, a pool that enforces memory limits (see below).

.. _htc-plugin-testing-memory:

Memory enforcement
^^^^^^^^^^^^^^^^^^

Some tests need HTCondor itself to hold a job that uses more memory than it
requested: ``test_pool_enforces_memory_limit`` and the ``cgroup`` cases of
``test_memory_scaling``. The other memory tests use the plugin's own hold
rule and don't need it.

* HTCondor's defaults enforce memory (``CGROUP_MEMORY_LIMIT_POLICY = hard``) on
  a host with cgroup v2 when HTCondor runs as root.
* A personal pool run as an ordinary user needs two more things: the setting

  .. code-block:: text

     CREATE_CGROUP_WITHOUT_ROOT = true

  and a cgroup that systemd delegates to HTCondor, for example by starting it
  with:

  .. code-block:: bash

     systemd-run --user --unit=personal-condor \
       -p Delegate=yes -p DelegateSubgroup=daemons \
       --setenv=CONDOR_CONFIG=<path>/etc/condor_config \
       <path>/sbin/condor_master -f

  On some HTCondor versions that isn't enough: HTCondor turns on the ``io``
  cgroup controller together with ``memory``, but systemd delegates only
  ``cpu``, ``memory`` and ``pids`` to ordinary users by default, so HTCondor
  can't set memory limits (its StarterLog shows errors writing
  ``cgroup.subtree_control``). Delegating ``io`` too takes root, e.g. a
  ``user@.service`` drop-in with ``Delegate=cpu io memory pids``.

* The ``cgroup`` cases assume the default rounding of memory requests to
  multiples of 128 MB (``MODIFY_REQUEST_EXPR_REQUESTMEMORY``).

If the pool doesn't hold such a job, ``test_pool_enforces_memory_limit``
and the ``cgroup`` cases **fail** rather than skip, and the message shows
the pool's memory settings. That way a pool that can't enforce memory can't
hide those tests. The exception is a pool with no Linux execute nodes
(e.g., a personal pool on macOS): HTCondor enforces memory only through
Linux cgroups, so there these tests skip. They also fail if the job used to
check this never starts, and then say so instead of blaming the memory
settings.

Running the live tests
^^^^^^^^^^^^^^^^^^^^^^

Turn them on with ``CTRL_BPS_HTCONDOR_LIVE_TESTS`` and run ``scons`` as
usual; the live tests then run together with the unit tests:

.. code-block:: bash

   CTRL_BPS_HTCONDOR_LIVE_TESTS=1 scons -j 8

The tests spend almost all their time waiting for HTCondor, so each pytest
worker uses hardly any CPU (about 200 MB of memory) and more workers help
even beyond the number of CPUs: on a pool with the settings below,
``scons -j 8`` took just over two minutes and ``scons -j 4`` about three and
a half.  pytest-xdist would normally hand the tests to its workers in large
blocks, so the live tests would run mostly one after another; when the live
tests are on, ``tests/conftest.py`` makes idle workers take waiting tests
instead (xdist's work stealing). On a pool with few free slots the tests'
jobs mostly queue behind each other, which does no harm but gives less
speedup.

To run only the live tests, for example to rerun one that failed, use pytest
directly:

.. code-block:: bash

   CTRL_BPS_HTCONDOR_LIVE_TESTS=1 pytest -rs -n 12 tests/test_live_htcondor.py

Here ``-n`` isn't limited by how many CPUs you have. Workers beyond the
number of live tests gain nothing. ``-rs`` shows why tests
were skipped, for example when no schedd answered.

How long they take
^^^^^^^^^^^^^^^^^^

The live tests pass with HTCondor's default settings, but then take several
times longer, mostly waiting for HTCondor's periodic checks. If the pool you
test on doesn't run large workflows, and you can change its configuration,
these settings bring ``pytest -n 12 tests/test_live_htcondor.py`` to under two
minutes:

.. list-table::
   :header-rows: 1

   * - Setting
     - Default
     - For testing
     - What it speeds up
   * - ``PERIODIC_EXPR_INTERVAL``
     - 60
     - 5
     - Releasing and removing held jobs (the memory tests).
   * - ``NEGOTIATOR_INTERVAL``
     - 60
     - 2
     - Matching idle jobs to slots.
   * - ``NEGOTIATOR_MIN_INTERVAL``
     - 5
     - 1
     - Matching idle jobs to slots.
   * - ``NEGOTIATOR_CYCLE_DELAY``
     - 20
     - 1
     - Matching idle jobs to slots.
   * - ``SCHEDD_MIN_INTERVAL``
     - 5
     - 1
     - The schedd evaluating its jobs and updating the collector.
   * - ``SCHEDD_INTERVAL``
     - 300
     - 5
     - Matching a job that is idle again, for example after HTCondor failed
       to start it on a slot; on some HTCondor versions the negotiator only
       learns of it at the schedd's next regular update.
   * - ``UPDATE_INTERVAL``
     - 300
     - 5
     - The negotiator seeing slots that have become free.
   * - ``DAGMAN_USER_LOG_SCAN_INTERVAL``
     - 5
     - 1
     - DAGMan noticing that a job has finished.
   * - ``CLAIM_WORKLIFE``
     - 1200
     - 5
     - Avoids reusing a slot whose previous job was held for exceeding its
       memory (see below).

``CLAIM_WORKLIFE`` doesn't make the tests faster by itself; it works around
an HTCondor problem. After a job is held for going over its memory, the
slot can stay busy for a while, and a job the schedd sends to that slot
again can wait several minutes before it starts. With a short
``CLAIM_WORKLIFE`` the schedd rarely reuses a slot, so the tests don't hit
this.

Don't use these on a pool that runs large workflows: they make the
negotiator, schedd and collector do much more work.

Looking at a run
^^^^^^^^^^^^^^^^

Each test session (one ``scons`` or ``pytest`` run) puts its runs in a new
directory, ``tests/.live_runs/session_<date>T<time>_<id>/`` (or under
``CTRL_BPS_HTCONDOR_LIVE_TMPDIR``), and prints that path at the end (with
``scons``, in ``tests/.tests/pytest-ctrl_bps_htcondor.xml.out``).
Each test's run is in ``<test name>_<id>/`` there:

* ``submit/``: the submit directory, as for any ``bps submit``. The
  ``*.dag.dagman.out`` file is the first place to look when a DAG misbehaves.
* ``events/``: what each job recorded about each of its attempts.
* ``live_job.sh``: the script every job runs.

The runs of the last 3 sessions are kept, whether their tests passed or
failed, like pytest's ``tmp_path`` directories. The usual LSST test
directories are removed after every test instead, but a live test's failure
usually depends on the state of the pool and may not happen again when you
rerun it, and a passed run is useful to compare with a failed one. Older
sessions are removed when a new one finishes.

* To keep more, set ``CTRL_BPS_HTCONDOR_LIVE_KEEP_SESSIONS`` to the number of
  sessions to keep, or to ``0`` to keep all of them. Do this, or copy the
  failed run elsewhere, before rerunning a failed test a few times: each
  rerun is a new session.
* ``scons --clean`` removes ``tests/.live_runs/``, but never a
  ``CTRL_BPS_HTCONDOR_LIVE_TMPDIR`` directory.

Stopping the tests
^^^^^^^^^^^^^^^^^^

A test that waits too long for its DAG removes the DAG and fails. Ctrl-C also
removes the DAGs of the tests that are running. If the test run is killed
outright, its DAGs keep running. The live tests' run names, which
``condor_q`` shows as batch names, start with ``bpslive_``. Their DAGs (and
the memory probe job) have ``bps_project == "ctrl_bps_htcondor_live"``, so
you can remove them, and with them all their jobs, with:

.. code-block:: bash

   condor_rm -constraint 'bps_project == "ctrl_bps_htcondor_live"'
