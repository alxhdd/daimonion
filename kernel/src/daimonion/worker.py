"""The worker: one process that takes items from every namespace's queue and runs them.

Written from spec/queue.hhhop.

Each item's handler runs as an async task, which suits work that mostly waits:
on Postgres, and later on a model. While an item runs, its claim is renewed;
a worker that dies stops renewing, the claim runs out, and another worker
takes the item.
"""

import asyncio
import contextlib
import logging
import os
import socket
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping

from daimonion.queue import RENEW_SECONDS, Item, Queue, Works
from daimonion.store.database import StoreUnavailable
from daimonion.store.setup import Namespace

logger = logging.getLogger(__name__)

# How often a worker looks, notification or not.
POLL_SECONDS = 2.0
# How many items of one namespace a worker runs at once.
AT_ONCE = 8
# How long running items get to finish when the worker is told to stop.
STOP_SECONDS = 20.0
# How often the daily kinds are looked at.
_SCHEDULE_SECONDS = 60.0


class Worker:
    def __init__(
        self,
        queues: Mapping[Namespace, Queue],
        works: Works,
        first: Callable[[], Awaitable[None]] | None = None,
        *,
        poll: float = POLL_SECONDS,
        stop_seconds: float = STOP_SECONDS,
    ) -> None:
        self._queues = queues
        self._works = works
        # What to do once before taking work: add what a start should add.
        self._first = first
        self._poll = poll
        self._stop_seconds = stop_seconds
        # The name its claims are made under. Two workers never share one.
        self.name = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._stopping = asyncio.Event()
        self._wakes: list[asyncio.Event] = []

    async def run(self) -> None:
        """Take and run work until told to stop."""
        logger.info("worker %s started", self.name)
        if self._first is not None:
            try:
                await self._first()
            except StoreUnavailable:
                logger.warning("what a start adds to the queue could not be added")
        await asyncio.gather(*(self._serve(name, queue) for name, queue in self._queues.items()))
        logger.info("worker %s stopped", self.name)

    def stop(self) -> None:
        """Claim nothing more. Running items get a while to finish, then are released."""
        self._stopping.set()
        for wake in self._wakes:
            wake.set()

    async def _serve(self, namespace: Namespace, queue: Queue) -> None:
        wake = asyncio.Event()
        self._wakes.append(wake)
        listening = asyncio.create_task(self._listen(queue, wake))
        running: set[asyncio.Task[None]] = set()

        def finished(task: asyncio.Task[None]) -> None:
            running.discard(task)
            # Room for another item, and one that waited on this one may now start.
            wake.set()

        scheduled = float("-inf")
        try:
            while not self._stopping.is_set():
                wake.clear()
                try:
                    if time.monotonic() - scheduled >= _SCHEDULE_SECONDS:
                        await queue.schedule(self._works)
                        scheduled = time.monotonic()
                    while len(running) < AT_ONCE and not self._stopping.is_set():
                        item = await queue.claim(self.name, self._works)
                        if item is None:
                            break
                        task = asyncio.create_task(self._run(namespace, queue, item))
                        running.add(task)
                        task.add_done_callback(finished)
                except StoreUnavailable:
                    logger.warning("the queue of %s cannot be reached just now", namespace)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(wake.wait(), self._poll)
        finally:
            listening.cancel()
            if running:
                _, left = await asyncio.wait(running, timeout=self._stop_seconds)
                for task in left:
                    task.cancel()
                if left:
                    await asyncio.wait(left)

    async def _listen(self, queue: Queue, wake: asyncio.Event) -> None:
        async for _ in queue.notifications():
            wake.set()

    async def _run(self, namespace: Namespace, queue: Queue, item: Item) -> None:
        running = asyncio.current_task()
        assert running is not None
        renewing = asyncio.create_task(self._renew(queue, item, running))
        try:
            await self._works.run(queue, namespace, item, self.name)
        except asyncio.CancelledError:
            # The worker is stopping, or the claim was lost. Releasing changes
            # nothing in the second case, since the item is no longer ours.
            with contextlib.suppress(StoreUnavailable):
                await queue.release(item.id, self.name)
        except StoreUnavailable:
            # It ran, and saying so failed. The claim runs out and it is run again.
            logger.warning("item %s (%s) ran but could not be marked", item.id, item.kind)
        finally:
            renewing.cancel()

    async def _renew(self, queue: Queue, item: Item, running: asyncio.Task[None]) -> None:
        while True:
            await asyncio.sleep(RENEW_SECONDS)
            try:
                if not await queue.renew(item.id, self.name):
                    logger.warning("the claim on item %s (%s) was lost", item.id, item.kind)
                    running.cancel()
                    return
            except StoreUnavailable:
                logger.warning("the claim on item %s could not be renewed just now", item.id)
