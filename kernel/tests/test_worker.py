"""A real worker on a real queue: woken by an addition, several items at once, a clean stop."""

import asyncio

import anyio
import pytest

from daimonion.queue import Job, Queue, Works
from daimonion.store.database import Database
from daimonion.store.setup import Namespace
from daimonion.worker import Worker

pytestmark = pytest.mark.anyio


async def test_an_addition_wakes_the_worker_without_waiting_for_its_next_look(
    database: Database, namespace: Namespace
) -> None:
    queue = Queue(database)
    ran = asyncio.Event()

    async def greet(job: Job) -> None:
        ran.set()

    works = Works()
    works.register("greet", greet)
    # Its own look comes once a minute, so only the notification can be what wakes it.
    worker = Worker({namespace: queue}, works, poll=60)
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(worker.run)
        # Let it find the queue empty and settle down to wait.
        await anyio.sleep(0.5)
        id = await queue.add("greet")
        with anyio.fail_after(5):
            await ran.wait()
            while (await queue.tree(id))[0].state != "done":
                await anyio.sleep(0.02)
        worker.stop()


async def test_items_that_wait_do_not_hold_each_other_up(
    database: Database, namespace: Namespace
) -> None:
    queue = Queue(database)
    started = {"a": asyncio.Event(), "b": asyncio.Event()}
    finished: list[str] = []

    async def wait_for_the_other(job: Job) -> None:
        # Each ends only once the other has started: one at a time would never end.
        mine, other = job.item.payload["me"], job.item.payload["other"]
        started[mine].set()
        await started[other].wait()
        finished.append(mine)

    works = Works()
    works.register("wait", wait_for_the_other)
    await queue.add("wait", {"me": "a", "other": "b"})
    await queue.add("wait", {"me": "b", "other": "a"})
    worker = Worker({namespace: queue}, works, poll=0.1)
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(worker.run)
        with anyio.fail_after(5):
            while len(finished) < 2:
                await anyio.sleep(0.02)
        worker.stop()


async def test_a_worker_told_to_stop_leaves_nothing_running_and_the_next_one_picks_it_up(
    database: Database, namespace: Namespace
) -> None:
    queue = Queue(database)
    begun = asyncio.Event()
    let_through = False
    finished: list[int] = []

    async def slow(job: Job) -> None:
        begun.set()
        if not let_through:
            await asyncio.Event().wait()  # never ends by itself
        finished.append(job.item.attempts)

    works = Works()
    works.register("slow", slow)
    id = await queue.add("slow")

    first = Worker({namespace: queue}, works, poll=0.1, stop_seconds=0.2)
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(first.run)
        with anyio.fail_after(5):
            await begun.wait()
        assert (await queue.listing(10)).running[0].claimed_by == first.name
        first.stop()
    # run() has returned: the item it could not finish is waiting again, not left as running.
    listing = await queue.listing(10)
    assert listing.running == [] and [line.id for line in listing.queued] == [id]
    assert listing.queued[0].attempts == 0

    let_through = True
    second = Worker({namespace: queue}, works, poll=0.1)
    assert second.name != first.name
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(second.run)
        with anyio.fail_after(5):
            while not finished:
                await anyio.sleep(0.02)
        second.stop()
    assert finished == [1]
    assert (await queue.tree(id))[0].state == "done"


async def test_what_a_start_adds_is_added_before_any_work_is_taken(
    database: Database, namespace: Namespace
) -> None:
    queue = Queue(database)
    seen: list[str] = []

    async def note(job: Job) -> None:
        seen.append(job.item.payload["from"])

    async def first() -> None:
        await queue.add("note", {"from": "the start"})

    works = Works()
    works.register("note", note)
    worker = Worker({namespace: queue}, works, first, poll=0.1)
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(worker.run)
        with anyio.fail_after(5):
            while not seen:
                await anyio.sleep(0.02)
        worker.stop()
    assert seen == ["the start"]
