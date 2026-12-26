.. _guide-optimizing:

============
 Optimizing
============

Introduction
============
The default configuration makes a lot of compromises. It's not optimal for
any single case, but works well enough for most situations.

There are optimizations that can be applied based on specific use cases.

Optimizations can apply to different properties of the running environment,
be it the time tasks take to execute, the amount of memory used, or
responsiveness at times of high load.

Ensuring Operations
===================

In the book Programming Pearls, Jon Bentley presents the concept of
back-of-the-envelope calculations by asking the question;

    ❝ How much water flows out of the Mississippi River in a day? ❞

The point of this exercise [*]_ is to show that there's a limit
to how much data a system can process in a timely manner.
Back of the envelope calculations can be used as a means to plan for this
ahead of time.

In Celery; If a task takes 10 minutes to complete,
and there are 10 new tasks coming in every minute, the queue will never
be empty. This is why it's very important
that you monitor queue lengths!

A way to do this is by :ref:`using Munin <monitoring-munin>`.
You should set up alerts, that'll notify you as soon as any queue has
reached an unacceptable size. This way you can take appropriate action
like adding new worker nodes, or revoking unnecessary tasks.

.. _`The back of the envelope`:
    http://books.google.com/books?id=kse_7qbWbjsC&pg=PA67

.. _optimizing-general-settings:

General Settings
================

.. _optimizing-connection-pools:

Broker Connection Pools
-----------------------

The broker connection pool is enabled by default since version 2.5.

You can tweak the :setting:`broker_pool_limit` setting to minimize
contention, and the value should be based on the number of
active threads/green-threads using broker connections.

.. _optimizing-transient-queues:

Using Transient Queues
----------------------

Queues created by Celery are persistent by default. This means that
the broker will write messages to disk to ensure that the tasks will
be executed even if the broker is restarted.

But in some cases it's fine that the message is lost, so not all tasks
require durability. You can create a *transient* queue for these tasks
to improve performance:

.. code-block:: python

    from kombu import Exchange, Queue

    task_queues = (
        Queue('celery', routing_key='celery'),
        Queue('transient', Exchange('transient', delivery_mode=1),
              routing_key='transient', durable=False),
    )


or by using :setting:`task_routes`:

.. code-block:: python

    task_routes = {
        'proj.tasks.add': {'queue': 'celery', 'delivery_mode': 'transient'}
    }


The ``delivery_mode`` changes how the messages to this queue are delivered.
A value of one means that the message won't be written to disk, and a value
of two (default) means that the message can be written to disk.

To direct a task to your new transient queue you can specify the queue
argument (or use the :setting:`task_routes` setting):

.. code-block:: python

    task.apply_async(args, queue='transient')

For more information see the :ref:`routing guide <guide-routing>`.

.. _optimizing-worker-settings:

Worker Settings
===============

.. _optimizing-prefetch-limit:

Prefetch Limits
---------------

*Prefetch* is a term inherited from AMQP that's often misunderstood
by users.

The prefetch limit is a **limit** for the number of tasks (messages) a worker
can reserve for itself. If it is zero, the worker will keep
consuming messages, not respecting that there may be other
available worker nodes that may be able to process them sooner [*]_,
or that the messages may not even fit in memory.

The worker's default prefetch limit (called the *prefetch count* in AMQP) is the
:setting:`worker_prefetch_multiplier` setting multiplied by the number
of concurrency slots [*]_ (processes/threads/green-threads).

If you have many tasks with a long duration you want
the multiplier value to be *one*: meaning it'll only reserve one
task per worker process at a time.

However -- If you have many short-running tasks, and throughput/round trip
latency is important to you, this number should be large. The worker is
able to process more tasks per second if the messages have already been
prefetched, and is available in memory. You may have to experiment to find
the best value that works for you. Values like 50 or 150 might make sense in
these circumstances. Say 64, or 128.

If you have a combination of long- and short-running tasks, the best option
is to use two worker nodes that are configured separately, and route
the tasks according to the run-time (see :ref:`guide-routing`).

Reserve one task at a time
--------------------------

The task message is only deleted from the queue after the task is
:term:`acknowledged`, so if the worker crashes before acknowledging the task,
it can be redelivered to another worker (or the same after recovery).

Note that an exception is considered normal operation in Celery and it will be acknowledged.
Acknowledgments are really used to safeguard against failures that can not be normally
handled by the Python exception system (i.e. power failure, memory corruption, hardware failure, fatal signal, etc.).
For normal exceptions you should use task.retry() to retry the task.

.. seealso::

    Notes at :ref:`faq-acks_late-vs-retry`.

When using the default of early acknowledgment, having a prefetch multiplier setting
of *one*, means the worker will reserve at most one extra task for every
worker process: or in other words, if the worker is started with
:option:`-c 10 <celery worker -c>`, the worker may reserve at most 20
tasks (10 acknowledged tasks executing, and 10 unacknowledged reserved
tasks) at any time.

Often users ask if disabling "prefetching of tasks" is possible, and it is
possible with a catch. You can have a worker only reserve as many tasks as
there are worker processes, with the condition that they are acknowledged
late (10 unacknowledged tasks executing for :option:`-c 10 <celery worker -c>`)

This condition is required because, with the default early acknowledgment,
a task is acknowledged just-in-time before being executed. Once that happens,
the task no longer counts as an unacknowledged reserved
message, so the broker is allowed to deliver another message up to the
prefetch limit. With late acknowledgment enabled, executing tasks remain
unacknowledged until they finish, which means they continue to occupy the
worker's prefetch slots and prevent extra tasks from being reserved.

For that, you need to enable  :term:`late acknowledgment`. Using this option over the
default behavior means a task that's already started executing will be
retried in the event of a power failure or the worker instance being killed
abruptly, so this also means the task must be :term:`idempotent`

You can enable this behavior by using the following configuration options:

.. code-block:: python

    task_acks_late = True
    worker_prefetch_multiplier = 1

If your tasks cannot be acknowledged late you can disable broker
prefetching by enabling :setting:`worker_disable_prefetch`. With this
setting the worker fetches a new task only when an execution slot is
free, preventing tasks from waiting behind long running ones on busy
workers. This can also be set from the command line using
:option:`--disable-prefetch <celery worker --disable-prefetch>`. This feature
is currently only supported when using Redis as the broker.

Memory Usage
------------

If you are experiencing high memory usage on a prefork worker, first you need
to determine whether the issue is also happening on the Celery master
process. The Celery master process's memory usage should not continue to
increase drastically after start-up. If you see this happening, it may indicate
a memory leak bug which should be reported to the Celery issue tracker.

If only your child processes have high memory usage, this indicates an issue
with your task.

Keep in mind, Python process memory usage has a "high watermark" and will not
return memory to the operating system until the child process has stopped. This
means a single high memory usage task could permanently increase the memory
usage of a child process until it's restarted. Fixing this may require adding
chunking logic to your task to reduce peak memory usage.

Celery workers have two main ways to help reduce memory usage due to the "high
watermark" and/or memory leaks in child processes: the
:setting:`worker_max_tasks_per_child` and :setting:`worker_max_memory_per_child`
settings.

You must be careful not to set these settings too low, or else your workers
will spend most of their time restarting child processes instead of processing
tasks. For example, if you use a :setting:`worker_max_tasks_per_child` of 1
and your child process takes 1 second to start, then that child process would
only be able to process a maximum of 60 tasks per minute (assuming the task ran
instantly). A similar issue can occur when your tasks always exceed
:setting:`worker_max_memory_per_child`.

.. _optimizing-pool-start-method:

Pool start method (fork vs spawn)
---------------------------------

.. versionadded:: 5.7

By default the prefork pool creates its child processes with ``fork()``
(:setting:`worker_pool_start_method` set to ``"fork"``). Forking is fast and
lets children share the parent's already-imported modules and memory through
copy-on-write, which is why it is the default and the right choice for most
deployments.

Forking is, however, **unsafe when the parent process has started threads or
relies on C-extensions that are not fork-safe**. Common offenders are gRPC
(used by some Google Cloud client libraries), ``psycopg`` and CUDA. After a
``fork()`` only the forking thread survives in the child, while locks held by
other threads remain locked forever, which typically shows up as children that
hang, deadlock, or crash with corrupted internal state -- especially after a
hard :setting:`task_time_limit` kill replaces a child.

If you hit these problems, set :setting:`worker_pool_start_method` to
``"spawn"`` so each child starts in a fresh interpreter::

    worker_pool_start_method = "spawn"

The trade-offs of ``"spawn"`` are slower start-up, higher memory usage (no
copy-on-write sharing), and the requirement that your app and task arguments
are picklable and that your worker entry point is guarded by
``if __name__ == '__main__':``.

.. _optimizing-prefork-memory-sharing:

Memory sharing with the prefork pool
------------------------------------

The prefork pool starts its children with ``fork()`` when
:setting:`worker_pool_start_method` is ``"fork"``. Each child begins with a
copy-on-write view of the master, so the modules and objects imported before
the fork stay shared until a page is written to.

The cyclic garbage collector works against this sharing. A full collection in
a child walks the garbage-collector header of every tracked object, including
long-lived objects inherited from the master. Updating those headers dirties
the pages that hold them, and the child gets a private copy even when it is
idle.

:func:`gc.freeze` moves the objects that exist at the time of the call to a
permanent generation that later collections do not walk. Calling it in the
master before the pool forks keeps those objects out of the collector's way
in every child.

Collect and freeze in the worker
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The smallest change is to collect and freeze from :signal:`worker_init`:

.. code-block:: python

    import gc

    from celery.signals import worker_init

    @worker_init.connect
    def freeze_gc_before_fork(**kwargs):
        gc.collect()
        gc.freeze()

Define the receiver in a module that the app imports before the worker
starts, for example next to the app definition.

:signal:`worker_init` is sent in the master after the app and task modules are
imported and before the pool starts, so the children inherit the frozen
objects. Children created later to replace workers that reach
:setting:`worker_max_tasks_per_child` or
:setting:`worker_max_memory_per_child` also inherit them, but objects created
in the master after ``worker_init`` are not frozen.

The collector may free objects during ``gc.collect()``, and a child can reuse
the pages that held them. Writing to those pages causes copy-on-write, so this
option only preserves part of the sharing.

Use the pattern from the gc documentation
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The :mod:`gc` documentation recommends a stronger sequence: disable automatic
collection early in the master, freeze right before the fork, and enable
collection in each child. Put the disable in a module that only the worker
process imports, so a web process that imports the app is not affected:

.. code-block:: python

    # gc_worker.py -- imported only by the worker process
    import gc

    gc.disable()  # before the app and task modules are imported

    from celery.signals import (
        worker_before_create_process,
        worker_init,
        worker_process_init,
    )
    from proj.celery import app  # noqa: F401

    @worker_init.connect
    def freeze_gc_after_imports(**kwargs):
        gc.freeze()

    @worker_before_create_process.connect
    def freeze_gc_before_fork(**kwargs):
        gc.freeze()

    @worker_process_init.connect
    def enable_gc_in_child(**kwargs):
        gc.enable()

Start the worker with ``celery -A gc_worker worker``. :signal:`worker_init`
freezes the objects loaded with the app and tasks.
:signal:`worker_before_create_process` runs in the master immediately before
each prefork child is created and freezes the objects created since the
previous call, including the objects created while the pool is being set up.

Celery's asynchronous prefork pool (``AsynPool``) calls ``gc.collect()`` right
after sending :signal:`worker_before_create_process`. Freezing in that
receiver puts the existing objects in the permanent generation before the
explicit collection runs. ``gc.disable()`` only stops automatic collections;
it does not skip explicit ``gc.collect()`` calls.

The blocking prefork pool (``BlockingPool``, used when the worker does not use
its event loop) does not send :signal:`worker_before_create_process`. There,
the ``worker_init`` freeze is the available hook, and objects created after it
are not frozen before the fork.

This pattern is only for the prefork pool with the ``fork`` start method.
:signal:`worker_process_init` is sent in each prefork child -- including the
replacement children created for :setting:`worker_max_tasks_per_child` and
:setting:`worker_max_memory_per_child` -- but not by the threads, gevent or
eventlet pools. Do not put ``gc.disable()`` in a module that non-worker
processes also import.

.. warning::

    The master keeps collection disabled, so cyclic garbage created in the
    master is never collected automatically and the master's memory can grow
    over time. That is the cost of keeping its pages stable for replacement
    children.

Measure the effect with PSS (the ``Pss`` field of
``/proc/<pid>/smaps_rollup`` on Linux), not RSS. RSS counts a shared page in
full for every process that maps it, so summing RSS across the master and
its children overstates total memory use and hides the savings from sharing.
PSS divides each shared page among the processes that share it.

.. note::

    ``gc.freeze()`` only reduces writes made by the garbage collector.
    Reference-count updates, allocator metadata, and native extensions can
    still modify shared pages, so no pattern here removes copy-on-write
    completely. Frozen objects are not collected again: collect before
    freezing when using the first pattern, and accept that cycles present at
    freeze time remain in the second.


.. _optimizing-non-prefork-memory:

Memory with pools other than prefork
------------------------------------

The threads, solo, eventlet and gevent pools run their tasks in the worker
process itself, so there is no child process to replace:
:setting:`worker_max_tasks_per_child` and
:setting:`worker_max_memory_per_child` do nothing with these pools, and the
memory a task used is released only if the worker process frees it.

Two things keep memory that a finished task no longer uses:

- The C library allocator. With glibc, threads that allocate at the same time
  are given their own malloc arenas, and a freed block stays in the arena it
  was allocated from for reuse by that thread. A worker with a few busy
  threads therefore keeps a peak's worth of memory in each arena.
- Reference cycles. Objects that refer to each other, such as the nodes of a
  parsed document, are only reclaimed by a full collection, which runs when
  the generational thresholds are crossed and may be a long way off.

Neither is a leak: live Python objects stay flat while resident memory grows.

Limit the malloc arenas
~~~~~~~~~~~~~~~~~~~~~~~

glibc allows up to ``8 * cores`` arenas by default, fewer on 32-bit platforms.
Setting :envvar:`MALLOC_ARENA_MAX` low gives the process fewer arenas, so a
freed block is more likely to be reused by the next allocation instead of the
process asking the operating system for more::

    MALLOC_ARENA_MAX=2 celery -A proj worker --pool=threads --concurrency=2

The trade-off is contention on the arena locks, which shows up as slower
allocation in a process with many allocating threads. Raise the value again if
throughput drops. This variable is read by glibc; musl and macOS ignore it.

Collect and trim
~~~~~~~~~~~~~~~~

``malloc_trim(0)`` asks glibc to return the free memory at the top of its
arenas to the operating system. Run a full collection first so that cycles are
freed before the trim, and freeze the objects that live for the whole worker so
the collection does not walk them:

.. code-block:: python

    import ctypes
    import gc

    from celery.signals import task_postrun, worker_ready

    try:
        malloc_trim = ctypes.CDLL("libc.so.6").malloc_trim
    except (OSError, AttributeError):  # not glibc
        malloc_trim = None

    @worker_ready.connect
    def freeze_gc(**kwargs):
        gc.collect()
        gc.freeze()

    @task_postrun.connect
    def collect_and_trim(**kwargs):
        gc.collect()
        if malloc_trim is not None:
            malloc_trim(0)

:func:`gc.freeze` moves the objects that exist at the time of the call to a
permanent generation that later collections skip, which keeps the collection
in a long-running worker small. Those objects are then never collected, which
is why :signal:`worker_ready` suits it: the modules and settings that exist by
then are meant to live as long as the worker.

Three caveats:

- ``malloc_trim`` is glibc-only, like :envvar:`MALLOC_ARENA_MAX`. On another
  platform, keep the collection and skip the trim.
- :signal:`task_postrun` is sent for eager tasks too, so a module that a web
  process also imports would collect there as well. Put the receiver in a
  module only the worker imports, or check ``app.conf.task_always_eager``.
- A full collection walks every tracked object, and its cost grows with the
  heap. Every task can be too often for a fast task: collect every *n* tasks,
  or only when resident memory has grown since the last trim.

Unlike the prefork sharing described above, this memory is private to the
worker process. Measure it with the process's RSS, or the container's memory
usage, across a load you know the size of.

.. rubric:: Footnotes

.. [*] The chapter is available to read for free here:
       `The back of the envelope`_. The book is a classic text. Highly
       recommended.

.. [*] RabbitMQ and other brokers deliver messages round-robin,
       so this doesn't apply to an active system. If there's no prefetch
       limit and you restart the cluster, there will be timing delays between
       nodes starting. If there are 3 offline nodes and one active node,
       all messages will be delivered to the active node.

.. [*] This is the concurrency setting; :setting:`worker_concurrency` or the
       :option:`celery worker -c` option.
