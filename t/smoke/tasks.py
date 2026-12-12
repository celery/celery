"""Smoke tests tasks."""

from __future__ import annotations

import os
import sys
from signal import SIGKILL
from time import sleep

import celery.utils
from celery import Task, current_app, group, shared_task, signature
from celery.canvas import Signature
from celery.exceptions import Ignore
from t.integration.tasks import *  # noqa
from t.integration.tasks import replaced_with_me


@shared_task
def noop(*args, **kwargs) -> None:
    return celery.utils.noop(*args, **kwargs)


@current_app.task(lazy=True)
def add_with_explicit_lazy_option(x, y):
    return x + y


@shared_task
def long_running_task(seconds: float = 1, verbose: bool = False) -> bool:
    from celery import current_task
    from celery.utils.log import get_task_logger

    logger = get_task_logger(current_task.name)

    logger.info("Starting long running task")

    for i in range(0, int(seconds)):
        sleep(1)
        if verbose:
            logger.info(f"Sleeping: {i}")

    logger.info("Finished long running task")

    return True


@shared_task(soft_time_limit=3, time_limit=5)
def soft_time_limit_lower_than_time_limit():
    sleep(4)


@shared_task(soft_time_limit=5, time_limit=3)
def soft_time_limit_must_exceed_time_limit():
    pass


@shared_task(bind=True)
def replace_with_task(self: Task, replace_with: Signature = None):
    if replace_with is None:
        replace_with = replaced_with_me.s()
    return self.replace(signature(replace_with))


@shared_task
def self_termination_sigkill():
    """Forceful termination."""
    os.kill(os.getpid(), SIGKILL)


@shared_task(default_retry_delay=0, max_retries=2)
def self_termination_sigkill_with_retries():
    """Forceful termination, with a limited number of retries."""
    os.kill(os.getpid(), SIGKILL)


@shared_task
def self_termination_system_exit():
    """Triggers a system exit to simulate a critical stop of the Celery worker."""
    sys.exit(1)


@shared_task(bind=True, default_retry_delay=3, max_retries=1)
def countdown_task_with_retry(self):
    """Task that fails once then succeeds. For cycle detection tests."""
    if self.request.retries < 1:
        raise self.retry(exc=Exception("Simulated failure"))
    return self.request.retries


@shared_task(bind=True, max_retries=2)
def non_eta_task_with_retries(self):
    """Task that fails twice then succeeds. For cycle detection tests."""
    if self.request.retries < 2:
        raise self.retry(exc=Exception("Simulated failure"), countdown=3)
    return self.request.retries


@shared_task(rate_limit="5/s")
def rate_limited_noop():
    """Do nothing, at most 5 times each second on each worker. For rate limit tests."""


@shared_task
def summarize_results(results):
    """Sum a list of results. For chord callback tests."""
    return sum(results)


@shared_task(time_limit=2)
def self_termination_delay_timeout():
    """Delays the execution to simulate a task timeout."""
    sleep(4)


@shared_task(bind=True, time_limit=2, acks_late=True, acks_on_timeout=False)
def exceeds_time_limit_on_first_delivery(self):
    """Exceeds its hard time limit on the first delivery, then returns."""
    if not self.request.delivery_info.get("redelivered"):
        sleep(4)
        return "first delivery"
    return "second delivery"


@shared_task
def self_termination_exhaust_memory():
    """Continuously allocates memory to simulate memory exhaustion."""
    mem = []
    while True:
        mem.append(" " * 10**6)


@shared_task
def kill_child_process_once(marker="/tmp/kill_child_process_once"):
    """Exit the pool child on the first delivery only, as if it were OOM killed."""
    if not os.path.exists(marker):
        open(marker, "w").close()
        os._exit(1)
    return "survived"


@shared_task
def ignores():
    raise Ignore()


@shared_task
def send_groups_without_waiting(count: int) -> None:
    """Send ``count`` groups of two tasks and drop their results."""
    for _ in range(count):
        group(noop.si(), noop.si()).apply_async()


@shared_task(bind=True)
def count_result_channels(self, count: int) -> int:
    """Send ``count`` more groups, then return how many channels this
    process's Redis result consumer keeps."""
    import gc

    gc.collect()
    for _ in range(count):
        group(noop.si(), noop.si()).apply_async()
    pubsub = self.backend.result_consumer._pubsub
    return len(pubsub.channels) if pubsub is not None else 0


@shared_task
def log_errback(request, exc, traceback):
    print(f"log_errback called for {request.id}")


@shared_task(bind=True)
def lose_process_before_storing_result(self):
    """SIGKILL this pool process when it's about to store the result.

    That is after the task's link or next chain step was sent.
    """
    def die(*args, **kwargs):
        os.kill(os.getpid(), SIGKILL)

    self.backend.mark_as_done = die
    return 1


@shared_task(bind=True, time_limit=2)
def exceed_time_limit_before_storing_result(self):
    """Hang until the hard time limit when about to store the result."""
    self.backend.mark_as_done = lambda *args, **kwargs: sleep(60)
    return 1
