.. _broker-lavinmq:


Using LavinMQ

LavinMQ is an open-source message broker that speaks AMQP 0-9-1. Celery uses the same amqp transport for it as for RabbitMQ, so there's nothing extra to install.
Installation & Configuration

All you need is the URL of your LavinMQ instance:

broker_url = 'amqp://myuser:mypassword@localhost:5672/myvhost'

If you connect over TLS, use amqps and port 5671 instead:

broker_url = 'amqps://myuser:mypassword@lavinmq.example.com:5671/myvhost'

The full list of broker options is in Broker Settings. Setting up the username, password and vhost is covered below.
Installing the LavinMQ Server

The quickest way to try LavinMQ is with Docker:

$ docker run --rm -it -p 5672:5672 -p 15672:15672 -v /tmp/amqp:/var/lib/lavinmq cloudamqp/lavinmq

On macOS you can install it with brew, then start it with a data directory:

$ brew install lavinmq
$ lavinmq -D /path/to/data

Linux packages and other options are in the LavinMQ installation guide.

AMQP clients connect on port 5672, and the management interface runs on port 15672.
Setting up LavinMQ

The default guest user can only connect from localhost, so you'll want a user and vhost of your own for Celery. Run these on the LavinMQ host:

$ lavinmqctl add_user myuser mypassword
$ lavinmqctl add_vhost myvhost
$ lavinmqctl set_permissions -p myvhost myuser ".*" ".*" ".*"

Replace myuser, mypassword and myvhost with your own values. The management interface can do the same thing if you'd rather click through it.
Queue Types

LavinMQ has no quorum queues. Keep task_default_queue_type and task_create_missing_queue_type set to classic (the default), and don't declare queues with x-queue-type: quorum.

That also means none of the quorum queue limitations applies. Autoscaling and ETA/Countdown tasks behave normally, and Celery won't switch on Native Delayed Delivery.
Long-Running Tasks

By default, Celery acknowledges a task right before it runs. If the worker dies halfway through, the task is gone. To keep it in LavinMQ until it has finished:

task_acks_late = True
task_reject_on_worker_lost = True
worker_prefetch_multiplier = 1

Now, if the worker's connection drops, LavinMQ hands its unacknowledged tasks to another worker. task_reject_on_worker_lost covers the other case, where only the pool process running the task dies. The catch is that a task may run twice, so your tasks need to be idempotent.

LavinMQ doesn't time out consumers unless you tell it to. If you do set a timeout (consumer_timeout in lavinmq.ini, or x-consumer-timeout on a queue), LavinMQ closes the channel once a task has been unacknowledged for too long, and the task is delivered again. Make the timeout longer than your slowest task. It also has to outlast your longest ETA/countdown, because the worker doesn't acknowledge those tasks until they run.
LavinMQ Queue Features

Delivery limits and priorities are both set through queue arguments.

    Note: If a queue already exists, LavinMQ won't let you redeclare it with different arguments. Delete it first, then let Celery declare it again.

Limiting Redeliveries

There's a downside to task_reject_on_worker_lost: a task that crashes its worker every time will be redelivered forever. You can stop that with x-delivery-limit. Once a task goes over the limit, LavinMQ moves it to the queue's dead letter exchange, or drops it if there isn't one.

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

Celery won't create celery.dlx for you. Set it up as a fanout exchange with a queue bound to it before starting the worker. The management interface is the easiest place to do this.
Message Priorities

Set task_queue_max_priority and Celery will declare its queues as LavinMQ priority queues:

task_queue_max_priority = 10
task_default_priority = 5
worker_prefetch_multiplier = 1

A task sent without a priority gets 0, the lowest. A priority above the maximum is treated as the maximum. LavinMQ stores each level separately, so don't use more levels than you need. Keep the prefetch multiplier at 1, too. Tasks a worker has already prefetched aren't reordered, so priorities only help while tasks are still waiting in LavinMQ.
Clustering

Only the leader in a LavinMQ cluster serves clients, but you can connect to any node and it will pass the connection on to the leader. If you list every node, Celery can still reach the cluster when one of them is down:

broker_url = [
    'amqp://myuser:mypassword@node1:5672/myvhost',
    'amqp://myuser:mypassword@node2:5672/myvhost',
    'amqp://myuser:mypassword@node3:5672/myvhost',
]

Setting up the cluster itself is covered in the LavinMQ clustering documentation.