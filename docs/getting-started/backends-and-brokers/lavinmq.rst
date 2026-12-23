
.. _broker-lavinmq:

=============
Using LavinMQ
=============

`LavinMQ <https://lavinmq.com/>`_ is an open-source message broker that speaks
AMQP 0-9-1. Celery uses the same AMQP transport for LavinMQ as it does for
RabbitMQ, so there is nothing extra to install.

Installation & Configuration
============================

All you need is the URL of your LavinMQ instance:

.. code-block:: python

    broker_url = 'amqp://myuser:mypassword@localhost:5672/myvhost'

If you connect over TLS, use ``amqps`` and port ``5671`` instead:

.. code-block:: python

    broker_url = 'amqps://myuser:mypassword@lavinmq.example.com:5671/myvhost'

The full list of broker options is in :ref:`broker-settings`. Setting up the
username, password and virtual host is covered below.

Installing the LavinMQ Server
=============================

The quickest way to try LavinMQ is with Docker:

.. code-block:: console

    $ docker run --rm -it -p 5672:5672 -p 15672:15672 \
        -v /tmp/amqp:/var/lib/lavinmq cloudamqp/lavinmq

On macOS, you can install it with Homebrew, then start it with a data directory:

.. code-block:: console

    $ brew install lavinmq
    $ lavinmq -D /path/to/data

Linux packages and other installation options are available in the
`LavinMQ installation guide <https://lavinmq.com/documentation/installation>`_.

AMQP clients connect on port ``5672``, and the management interface runs on
port ``15672``.

Setting up LavinMQ
==================

The default ``guest`` user can only connect from localhost, so you will want
a user and virtual host of your own for Celery. Run these commands on the
LavinMQ host:

.. code-block:: console

    $ lavinmqctl add_user myuser mypassword
    $ lavinmqctl add_vhost myvhost
    $ lavinmqctl set_permissions -p myvhost myuser ".*" ".*" ".*"

Replace ``myuser``, ``mypassword`` and ``myvhost`` with your own values.
The management interface provides the same functionality if you prefer to
configure everything through the UI.

Queue Types
===========

LavinMQ does not support quorum queues. Keep
:setting:`task_default_queue_type` and
:setting:`task_create_missing_queue_type` set to ``classic`` (the default),
and do not declare queues with ``x-queue-type: quorum``.

This also means that none of the quorum queue limitations apply. Autoscaling
and ETA/countdown tasks behave normally, and Celery will not enable Native
Delayed Delivery.

Long-Running Tasks
==================

By default, Celery acknowledges a task just before it runs. If the worker
dies while executing the task, the task is lost. To keep it in LavinMQ until
it has finished, configure the following settings:

.. code-block:: python

    task_acks_late = True
    task_reject_on_worker_lost = True
    worker_prefetch_multiplier = 1

Now, if the worker's connection drops, LavinMQ delivers its unacknowledged
tasks to another worker. ``task_reject_on_worker_lost`` covers the other
case, where only the pool process running the task dies.

The trade-off is that a task may run more than once, so your tasks should
be idempotent.

LavinMQ does not time out consumers unless you configure a timeout. If you
set one using ``consumer_timeout`` in ``lavinmq.ini`` or
``x-consumer-timeout`` on a queue, LavinMQ closes the channel once a task
has remained unacknowledged for too long, and the task is delivered again.

Make the timeout longer than your slowest task. It must also outlast your
longest ETA/countdown, because the worker does not acknowledge those tasks
until they run.

LavinMQ Queue Features
======================

Delivery limits and priorities are both configured through queue arguments.

.. note::

    If a queue already exists, LavinMQ will not let you redeclare it with
    different arguments. Delete it first, then let Celery declare it again.

Limiting Redeliveries
---------------------

There is a downside to ``task_reject_on_worker_lost``: a task that crashes
its worker every time will be redelivered indefinitely.

You can prevent this using ``x-delivery-limit``. Once a task exceeds the
limit, LavinMQ moves it to the queue's dead-letter exchange, or drops it if
no dead-letter exchange is configured.

.. code-block:: python

    from kombu import Exchange, Queue

    task_queues = [
        Queue(
            'celery',
            Exchange('celery', type='direct'),
            routing_key='celery',
            queue_arguments={
                'x-delivery-limit': 5,
                'x-dead-letter-exchange': 'celery.dlx',
            },
        ),
    ]

Celery will not create ``celery.dlx`` for you. Set it up as a fanout
exchange with a queue bound to it before starting the worker. The
management interface is the easiest place to do this.

Message Priorities
------------------

Set :setting:`task_queue_max_priority` and Celery will declare its queues as
LavinMQ priority queues:

.. code-block:: python

    task_queue_max_priority = 10
    task_default_priority = 5
    worker_prefetch_multiplier = 1

A task sent without a priority is assigned priority ``0``, the lowest
priority. A priority above the configured maximum is treated as the maximum.

LavinMQ stores each priority level separately, so avoid using more levels
than you need. Keep the prefetch multiplier at ``1`` as well. Tasks that a
worker has already prefetched are not reordered, so priorities only help
while tasks are still waiting in LavinMQ.

Clustering
==========

Only the leader in a LavinMQ cluster serves clients, but you can connect to
any node and it will forward the connection to the leader.

If you list every node, Celery can still reach the cluster when one of the
nodes is unavailable:

.. code-block:: python

    broker_url = [
        'amqp://myuser:mypassword@node1:5672/myvhost',
        'amqp://myuser:mypassword@node2:5672/myvhost',
        'amqp://myuser:mypassword@node3:5672/myvhost',
    ]

Setting up the cluster itself is covered in the
`LavinMQ clustering documentation <https://lavinmq.com/documentation/clustering>`_.
