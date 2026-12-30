"""The queue of one namespace, against real Postgres, with a clock the test moves.

Nothing here sleeps: a later start, a claim that runs out and the wait before a
retry are all reached by moving the clock and draining again.
"""

import asyncio
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, time, timedelta

import psycopg
import pytest

from daimonion.queue import (
    BACKOFF_SECONDS,
    LEASE_SECONDS,
    QUEUE_DAYS,
    STUCK_SECONDS,
    ItemNotRemovable,
    Job,
    Queue,
    UnknownItem,
    Works,
    remove_item,
)
from daimonion.settings import Settings
from daimonion.store.database import Connection, Database, StoreUnavailable
from daimonion.store.setup import AdminConnection, Namespace

pytestmark = pytest.mark.anyio

START = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)


class Clock:
    """Time that stands still until the test moves it."""

    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now

    def forward(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def queue(database: Database, clock: Clock) -> Queue:
    return Queue(database, clock)


class Ran:
    """A handler that notes what it was given, and fails as often as it is told to."""

    def __init__(self, failures: int = 0) -> None:
        self.jobs: list[Job] = []
        self._failures = failures

    async def __call__(self, job: Job) -> None:
        self.jobs.append(job)
        if len(self.jobs) <= self._failures:
            raise RuntimeError("made-up\nfailure")


def works_with(**handlers: Callable[[Job], object]) -> Works:
    works = Works()
    for kind, handler in handlers.items():
        works.register(kind, handler)  # pyright: ignore[reportArgumentType]
    return works


async def test_an_item_carries_its_kind_payload_start_time_and_key(
    queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    ran = Ran()
    works = works_with(greet=ran)
    await queue.add("greet", {"name": "Ada"}, at=START + timedelta(minutes=2), key="ada")

    # Not before its start time.
    assert await works.drain(queue, namespace) == 0
    clock.forward(119)
    assert await works.drain(queue, namespace) == 0
    clock.forward(1)
    assert await works.drain(queue, namespace) == 1

    (job,) = ran.jobs
    assert (job.namespace, job.item.kind, job.item.key) == (namespace, "greet", "ada")
    assert job.item.payload == {"name": "Ada"} and job.item.attempts == 1
    # Done, so no longer listed, and not run again.
    listing = await queue.listing(10)
    assert (listing.queued, listing.running, listing.failed) == ([], [], [])
    assert await works.drain(queue, namespace) == 0


async def test_one_handler_per_kind_and_an_unknown_kind_is_left_alone(
    queue: Queue, namespace: Namespace
) -> None:
    works = works_with(known=Ran())
    with pytest.raises(ValueError, match="already has a handler"):
        works.register("known", Ran())

    await queue.add("from_a_newer_kernel")
    assert await works.drain(queue, namespace) == 0
    (waiting,) = (await queue.listing(10)).queued
    assert waiting.kind == "from_a_newer_kernel"


async def test_a_transaction_that_rolls_back_leaves_no_item(
    queue: Queue, database: Database
) -> None:
    async def work(conn: Connection) -> None:
        await queue.enqueue(conn, "greet", {"name": "Ada"})
        raise RuntimeError("something else in the transaction failed")

    with pytest.raises(RuntimeError):
        await database.run(work)
    assert (await queue.listing(10)).queued == []

    # And one that commits stores it.
    async def good(conn: Connection) -> None:
        await queue.enqueue(conn, "greet", {"name": "Ada"})

    await database.run(good)
    assert len((await queue.listing(10)).queued) == 1


async def test_two_workers_never_hold_the_same_item(queue: Queue) -> None:
    works = works_with(greet=Ran())
    added = {await queue.add("greet", {"n": n}) for n in range(5)}

    # Twelve claims at once, from twelve workers, over several connections.
    claims = await asyncio.gather(*(queue.claim(f"w{n}", works) for n in range(12)))
    held = [item.id for item in claims if item is not None]
    assert len(held) == 5 and set(held) == added


async def test_a_dead_workers_item_is_retried_with_a_longer_wait_then_kept_as_failed(
    queue: Queue, clock: Clock
) -> None:
    works = Works()
    works.register("greet", Ran(), attempts=3)
    id = await queue.add("greet")

    first = await queue.claim("w1", works)
    assert first is not None and first.attempts == 1
    # w1 is never heard of again. While its claim holds, nobody else gets the item.
    clock.forward(LEASE_SECONDS - 1)
    assert await queue.claim("w2", works) is None
    (running,) = (await queue.listing(10)).running
    assert running.claimed_by == "w1" and not running.stuck

    # The claim runs out: the item is seen as stuck, then given back with a wait.
    clock.forward(2)
    assert [line.id for line in (await queue.listing(10)).stuck] == [id]
    assert await queue.claim("w2", works) is None
    (waiting,) = (await queue.listing(10)).queued
    assert waiting.error == "the worker stopped answering"
    assert waiting.run_at == clock.now + timedelta(seconds=BACKOFF_SECONDS)
    # What the dead worker says later changes nothing: the item is no longer its own.
    assert await queue.done(id, "w1") is False
    assert await queue.renew(id, "w1") is False

    clock.forward(BACKOFF_SECONDS)
    second = await queue.claim("w2", works)
    assert second is not None and (second.id, second.attempts) == (id, 2)
    # The handler raises: four times the wait before the third try.
    assert await queue.failed(id, "w2", "boom", 3) == "pending"
    assert await queue.claim("w2", works) is None
    clock.forward(BACKOFF_SECONDS * 4 - 1)
    assert await queue.claim("w2", works) is None
    clock.forward(1)
    third = await queue.claim("w2", works)
    assert third is not None and third.attempts == 3

    # The limit: marked failed and kept, with what went wrong.
    assert await queue.failed(id, "w2", "boom again", 3) == "failed"
    clock.forward(100_000)
    assert await queue.claim("w2", works) is None
    listing = await queue.listing(10)
    (kept,) = listing.failed
    assert (kept.id, kept.state, kept.attempts, kept.error) == (id, "failed", 3, "boom again")
    assert listing.queued == [] and listing.running == []


async def test_a_handler_that_raises_is_tried_again_and_its_error_is_one_line(
    queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    ran = Ran(failures=1)
    works = works_with(greet=ran)
    await queue.add("greet")

    assert await works.drain(queue, namespace) == 1
    (waiting,) = (await queue.listing(10)).queued
    assert waiting.error == "RuntimeError: made-up failure" and waiting.attempts == 1
    assert await works.drain(queue, namespace) == 0
    clock.forward(BACKOFF_SECONDS)
    assert await works.drain(queue, namespace) == 1
    assert [job.item.attempts for job in ran.jobs] == [1, 2]
    assert (await queue.listing(10)).queued == []


async def test_a_key_with_a_pending_item_moves_it_instead_of_adding_a_second(
    queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    ran = Ran()
    works = works_with(consolidate=ran, other=Ran())
    quiet = timedelta(minutes=2)

    first = await queue.add("consolidate", {"turn": 1}, at=clock.now + quiet, key="session-1")
    clock.forward(60)
    again = await queue.add("consolidate", {"turn": 2}, at=clock.now + quiet, key="session-1")
    assert again == first
    (waiting,) = (await queue.listing(10)).queued
    assert waiting.run_at == START + timedelta(minutes=3)

    # The same key under another kind, another key, and no key at all are items of their own.
    await queue.add("other", key="session-1", at=clock.now + quiet)
    await queue.add("consolidate", key="session-2", at=clock.now + quiet)
    await queue.add("consolidate", at=clock.now + quiet)
    await queue.add("consolidate", at=clock.now + quiet)
    assert len((await queue.listing(10)).queued) == 5

    # Two minutes after the first turn nothing runs; two minutes after the second it does.
    clock.forward(60)
    assert await works.drain(queue, namespace) == 0
    clock.forward(60)
    assert await works.drain(queue, namespace) == 5
    assert {"turn": 2} in [job.item.payload for job in ran.jobs]
    assert {"turn": 1} not in [job.item.payload for job in ran.jobs]

    # Once it has run, the key is free: the next addition is a new item.
    assert await queue.add("consolidate", key="session-1") != first


async def test_a_kind_and_key_runs_one_item_at_a_time(queue: Queue, clock: Clock) -> None:
    works = works_with(read=Ran())
    await queue.add("read", key="session-1")
    running = await queue.claim("w1", works)
    assert running is not None

    # More arrives for the session while it is being read.
    newer = await queue.add("read", key="session-1")
    assert newer != running.id
    assert await queue.claim("w2", works) is None

    # The first try fails. The newer item will do the work, so the old one is not queued twice.
    assert await queue.failed(running.id, "w1", "boom", 5) == "replaced"
    after = await queue.claim("w2", works)
    assert after is not None and after.id == newer
    assert [line.state for line in await queue.tree(running.id)] == ["replaced"]


async def test_an_exclusive_kind_runs_one_item_at_a_time(queue: Queue) -> None:
    works = Works()
    works.register("sweep", Ran(), exclusive=True)
    works.register("greet", Ran())
    for _ in range(2):
        await queue.add("sweep")
        await queue.add("greet")

    claims = await asyncio.gather(*(queue.claim("w1", works) for _ in range(6)))
    held = [item for item in claims if item is not None]
    assert sorted(item.kind for item in held) == ["greet", "greet", "sweep"]

    # The second sweep starts once the first is done.
    (sweeping,) = (item for item in held if item.kind == "sweep")
    assert await queue.done(sweeping.id, "w1")
    second = await queue.claim("w2", works)
    assert second is not None and second.kind == "sweep"


async def test_an_item_adds_children_and_the_tree_is_visible(
    queue: Queue, namespace: Namespace
) -> None:
    async def nightly(job: Job) -> None:
        await job.add("tidy")
        await job.add("summarise", {"day": "monday"})

    async def summarise(job: Job) -> None:
        await job.add("check_in")

    works = works_with(nightly=nightly, tidy=Ran(), summarise=summarise, check_in=Ran())
    root = await queue.add("nightly")
    unrelated = await queue.add("tidy")
    assert await works.drain(queue, namespace) == 5

    tree = await queue.tree(root)
    assert [line.kind for line in tree] == ["nightly", "tidy", "summarise", "check_in"]
    assert all(line.state == "done" for line in tree)
    by_kind = {line.kind: line for line in tree}
    assert by_kind["nightly"].parent is None
    assert by_kind["tidy"].parent == by_kind["summarise"].parent == root
    assert by_kind["check_in"].parent == by_kind["summarise"].id
    # Asked from anywhere in it, the tree is the same; another item is not in it.
    assert await queue.tree(by_kind["check_in"].id) == tree
    assert [line.id for line in await queue.tree(unrelated)] == [unrelated]
    with pytest.raises(UnknownItem):
        await queue.tree(uuid.uuid7())  # pyright: ignore[reportArgumentType]


async def test_a_daily_kind_is_due_once_a_day_and_once_after_days_away(
    queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    ran = Ran()
    works = Works()
    works.register("sweep", ran, exclusive=True, daily=time(3, 0))

    # It is noon. The next three in the morning is tomorrow's.
    assert await works.drain(queue, namespace) == 0
    (waiting,) = (await queue.listing(10)).queued
    assert waiting.run_at == datetime(2026, 12, 30, 3, 0, tzinfo=UTC)
    assert await queue.schedule(works) == 0

    clock.now = datetime(2026, 12, 30, 3, 0, 1, tzinfo=UTC)
    assert await works.drain(queue, namespace) == 1
    # The next day's is added, and nothing runs before it.
    assert await works.drain(queue, namespace) == 0
    (waiting,) = (await queue.listing(10)).queued
    assert waiting.run_at == datetime(2026, 12, 31, 3, 0, tzinfo=UTC)

    # The kernel is down for four days. It catches up with one run, not four.
    clock.now = datetime(2027, 1, 4, 9, 0, tzinfo=UTC)
    assert await works.drain(queue, namespace) == 1
    assert await works.drain(queue, namespace) == 0
    assert len(ran.jobs) == 2


async def test_work_that_nobody_takes_is_listed_as_stuck(queue: Queue, clock: Clock) -> None:
    await queue.add("greet")
    await queue.add("greet", at=clock.now + timedelta(hours=1))
    clock.forward(STUCK_SECONDS)
    assert (await queue.listing(10)).stuck == []
    clock.forward(1)
    listing = await queue.listing(10)
    assert len(listing.queued) == 2 and len(listing.stuck) == 1
    assert listing.stuck[0].run_at == START


async def test_a_released_item_is_due_at_once_and_the_attempt_is_not_counted(
    queue: Queue, clock: Clock
) -> None:
    works = works_with(greet=Ran())
    id = await queue.add("greet")
    first = await queue.claim("w1", works)
    assert first is not None

    await queue.release(id, "w1")
    again = await queue.claim("w2", works)
    assert again is not None and (again.id, again.attempts) == (id, 1)
    # Released by a worker that does not hold it: nothing happens.
    await queue.release(id, "w1")
    assert (await queue.listing(10)).running[0].claimed_by == "w2"


async def test_the_agent_login_cannot_change_what_an_item_is_and_the_owner_login_changes_nothing(
    queue: Queue, database: Database, settings: Settings, namespace: Namespace
) -> None:
    id = await queue.add("greet")

    async def become_another_kind(conn: Connection) -> None:
        await conn.execute("UPDATE queue_items SET kind = 'sweep' WHERE id = %s", (id,))

    with pytest.raises(StoreUnavailable):
        await database.run(become_another_kind)

    with psycopg.connect(settings.owner_conninfo(namespace)) as owner:
        assert owner.execute("SELECT kind FROM queue_items").fetchall() == [("greet",)]
        for forbidden in ("UPDATE queue_items SET state = 'done'", "DELETE FROM queue_items"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege), owner.transaction():
                owner.execute(forbidden)


async def test_a_clean_run_is_removed_after_thirty_days_and_anything_else_stays(
    queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    async def gives_up(job: Job) -> None:
        raise RuntimeError("never works")

    works = Works()
    works.register("clean", Ran())
    works.register("second_try", Ran(failures=1))
    works.register("gives_up", gives_up, attempts=1)
    works.register("read", Ran())

    clean = await queue.add("clean")
    second_try = await queue.add("second_try")
    gave_up = await queue.add("gives_up")
    assert await works.drain(queue, namespace) == 3
    clock.forward(BACKOFF_SECONDS)
    assert await works.drain(queue, namespace) == 1
    # And one that lost a race: replaced by a newer item for the same key.
    await queue.add("read", key="session-1")
    raced = await queue.claim("w1", works)
    assert raced is not None
    newer = await queue.add("read", key="session-1")
    assert await queue.failed(raced.id, "w1", "boom", 5) == "replaced"
    assert await works.drain(queue, namespace) == 1

    # What did not run cleanly is listed for the owner, each with what went wrong.
    listing = await queue.listing(10)
    assert [line.id for line in listing.failed] == [gave_up]
    assert {line.id: (line.state, line.error) for line in listing.unclean} == {
        second_try: ("done", "RuntimeError: made-up failure"),
        raced.id: ("replaced", "boom"),
    }

    async def held() -> set[object]:
        ids = (clean, second_try, gave_up, raced.id, newer)
        found: set[object] = set()
        for id in ids:
            try:
                await queue.tree(id)
                found.add(id)
            except UnknownItem:
                pass
        return found

    clock.forward(QUEUE_DAYS * 86400 - 60)
    assert await queue.sweep() == 0
    clock.forward(120)
    # The two clean runs go. The retried, the failed and the replaced stay, however old.
    assert await queue.sweep() == 2
    assert await held() == {second_try, gave_up, raced.id}
    clock.forward(365 * 86400)
    assert await queue.sweep() == 0
    assert await held() == {second_try, gave_up, raced.id}


async def test_a_tree_is_kept_whole_while_any_part_of_it_is_kept(
    queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    async def parent(job: Job) -> None:
        await job.add("clean_child")
        await job.add("failing_child")

    async def fails(job: Job) -> None:
        raise RuntimeError("never works")

    works = Works()
    works.register("parent", parent)
    works.register("clean_child", Ran())
    works.register("failing_child", fails, attempts=1)
    root = await queue.add("parent")
    assert await works.drain(queue, namespace) == 3

    clock.forward(QUEUE_DAYS * 86400 + 60)
    # The clean child goes. The parent ran cleanly too, but still has the failed child beneath it.
    assert await queue.sweep() == 1
    assert [line.kind for line in await queue.tree(root)] == ["parent", "failing_child"]


async def test_the_owner_removes_what_did_not_run_cleanly_and_nothing_else(
    admin: AdminConnection, queue: Queue, namespace: Namespace, clock: Clock
) -> None:
    async def parent(job: Job) -> None:
        await job.add("child")
        raise RuntimeError("after adding a child")

    works = Works()
    works.register("parent", parent, attempts=1)
    works.register("child", Ran(failures=5), attempts=1)
    works.register("clean", Ran())
    root = await queue.add("parent")
    clean = await queue.add("clean")
    assert await works.drain(queue, namespace) == 3
    waiting = await queue.add("clean", at=clock.now + timedelta(hours=1))
    (_, child) = await queue.tree(root)

    def remove(id: object) -> str:
        return remove_item(admin, namespace, id).state  # pyright: ignore[reportArgumentType]

    # Not what is still to run, not a clean run, not an item with others beneath it.
    for id, why in ((waiting, "has not finished"), (clean, "ran cleanly"), (root, "beneath it")):
        with pytest.raises(ItemNotRemovable, match=why):
            await asyncio.to_thread(remove, id)
    with pytest.raises(UnknownItem):
        await asyncio.to_thread(remove, uuid.uuid7())

    # The failed child, then the failed parent it was beneath.
    assert await asyncio.to_thread(remove, child.id) == "failed"
    assert await asyncio.to_thread(remove, root) == "failed"
    assert (await queue.listing(10)).failed == []
    with pytest.raises(UnknownItem):
        await queue.tree(root)


async def test_an_older_namespace_gains_the_queue(
    admin: AdminConnection, namespace: Namespace
) -> None:
    with admin.connect("daimonion_" + namespace) as conn:
        assert conn.execute(
            "SELECT 1 FROM schema_migrations WHERE name = '0004_queue.sql'"
        ).fetchone()
