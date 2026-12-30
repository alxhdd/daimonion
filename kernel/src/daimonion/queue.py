"""The queue of one namespace, and the kinds of work the kernel knows.

Written from spec/queue.hhhop.

Anything slow is added here as an item and run later by a worker process, so
no face waits for it. The queue is a table in the namespace's own database. An
item added inside a transaction is stored with everything else that
transaction stores, or not at all.

An item that ran cleanly is removed 30 days after it finished. One that did
not stays until the owner has looked at it and removes it.

An item may be run more than once: a worker can die after doing the work and
before saying so. Every handler must therefore be safe to repeat.
"""

import asyncio
import logging
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from typing import Any, Literal, LiteralString, NewType

from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb

from daimonion.store.database import Connection, Database
from daimonion.store.setup import DATABASE_PREFIX, AdminConnection, Namespace

logger = logging.getLogger(__name__)

# The Postgres notification an addition sends, so a worker need not wait for
# its next look. A notification stays inside its database.
QUEUE_CHANNEL = "daimonion_queue"
# How long a claim holds without being renewed, and how often it is renewed.
LEASE_SECONDS = 60
RENEW_SECONDS = 20
# How often an item is tried before it is marked failed, unless its kind says otherwise.
ATTEMPTS = 5
# The wait before the second try; four times longer before each later one.
BACKOFF_SECONDS = 30
BACKOFF_LIMIT_SECONDS = 3600
# A pending item this long past its start time counts as stuck.
STUCK_SECONDS = 300
# How long an item that ran cleanly is kept after it finished: the same as a
# transcript's raw copy.
QUEUE_DAYS = 30
# The key of the one pending item a daily kind has.
DAILY_KEY = "daily"

# Any number will do, as long as every claim asks for the same one. Advisory
# locks belong to a database, so each namespace has its own.
_CLAIM_LOCK = 0x51554555

ItemId = NewType("ItemId", uuid.UUID)
ItemState = Literal["pending", "running", "done", "failed", "replaced"]
Payload = Mapping[str, Any]
Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)


class ItemNotRemovable(Exception):
    """The item is not one the owner removes: it is still to run, ran cleanly, or has children."""


class UnknownItem(Exception):
    def __init__(self, item: ItemId) -> None:
        super().__init__(f"there is no item {item} on this namespace's queue")
        self.item = item


@dataclass(frozen=True)
class Item:
    """One piece of work, as a worker holds it."""

    id: ItemId
    kind: str
    payload: dict[str, Any]
    key: str | None
    run_at: datetime
    # How often it has been claimed, this time included.
    attempts: int
    parent: ItemId | None


@dataclass(frozen=True)
class ItemLine:
    """An item as the owner side lists it."""

    id: ItemId
    kind: str
    key: str | None
    state: ItemState
    created_at: datetime
    run_at: datetime
    attempts: int
    parent: ItemId | None
    claimed_by: str | None
    finished_at: datetime | None
    error: str | None
    # Worked out when asked: see Queue.listing.
    stuck: bool


@dataclass(frozen=True)
class Listing:
    queued: list[ItemLine]
    running: list[ItemLine]
    failed: list[ItemLine]
    # Finished, but not cleanly: replaced, or done after a try that went wrong.
    unclean: list[ItemLine]

    @property
    def stuck(self) -> list[ItemLine]:
        return [line for line in self.running + self.queued if line.stuck]


_LINE = (
    "id, kind, key, state, created_at, run_at, attempts, parent, claimed_by,"
    " finished_at, error, claim_until"
)


class Queue:
    """The queue of one namespace.

    Every time it stores or compares comes from `clock`, never from Postgres,
    so a test moves time by moving the clock.
    """

    def __init__(self, database: Database, clock: Clock = utc_now) -> None:
        self._database = database
        self._clock = clock

    async def enqueue(
        self,
        conn: Connection,
        kind: str,
        payload: Payload | None = None,
        *,
        at: datetime | None = None,
        key: str | None = None,
        parent: ItemId | None = None,
    ) -> ItemId:
        """Add an item inside the caller's transaction. `at` is the earliest start.

        With a key that already has a pending item of this kind, nothing is
        added: that item's start time and payload become the ones given, and
        its id is returned. This is how "two minutes after the last turn" is
        said: every turn adds the same key, two minutes ahead.
        """
        now = self._clock()
        cursor = await conn.execute(
            "INSERT INTO queue_items (id, created_at, kind, payload, key, run_at, parent)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s)"
            # Names the partial unique index: only a pending row can be in the way.
            " ON CONFLICT (kind, key) WHERE state = 'pending' AND key IS NOT NULL"
            " DO UPDATE SET run_at = EXCLUDED.run_at, payload = EXCLUDED.payload"
            " RETURNING id",
            (uuid.uuid7(), now, kind, Jsonb(dict(payload or {})), key, at or now, parent),
        )
        row = await cursor.fetchone()
        assert row is not None
        # Sent by Postgres when the transaction commits, and not at all if it
        # rolls back.
        await conn.execute("SELECT pg_notify(%s, '')", (QUEUE_CHANNEL,))
        return ItemId(row[0])

    async def add(
        self,
        kind: str,
        payload: Payload | None = None,
        *,
        at: datetime | None = None,
        key: str | None = None,
        parent: ItemId | None = None,
    ) -> ItemId:
        """Add an item in a transaction of its own, for when nothing else is being stored."""

        async def work(conn: Connection) -> ItemId:
            return await self.enqueue(conn, kind, payload, at=at, key=key, parent=parent)

        return await self._database.run(work)

    async def schedule(self, works: Works) -> int:
        """Add the next item of every daily kind that has none pending. Returns how many.

        An hour missed while the kernel was down leaves its item pending and
        past due, so it runs once when a worker is back.
        """
        now = self._clock()

        async def work(conn: Connection) -> int:
            added = 0
            for kind, hour in works.daily().items():
                due = datetime.combine(now.date(), hour, tzinfo=UTC)
                if due <= now:
                    due += timedelta(days=1)
                cursor = await conn.execute(
                    "INSERT INTO queue_items (id, created_at, kind, key, run_at)"
                    " VALUES (%s, %s, %s, %s, %s)"
                    " ON CONFLICT (kind, key) WHERE state = 'pending' AND key IS NOT NULL"
                    " DO NOTHING",
                    (uuid.uuid7(), now, kind, DAILY_KEY, due),
                )
                added += max(cursor.rowcount, 0)
            return added

        return await self._database.run(work)

    async def claim(self, worker: str, works: Works) -> Item | None:
        """Take the pending item due soonest that this worker can run.

        Claims are made one at a time per namespace, under one advisory lock.
        That is what lets the rules below be checked and relied on: an item is
        never run twice at once, an exclusive kind runs one item at a time, and
        so does a kind and key.
        """
        now = self._clock()

        async def work(conn: Connection) -> Item | None:
            # Held until this transaction ends. A second claim waits here.
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_CLAIM_LOCK,))

            # A claim that ran out: its worker died, or lost its way here.
            cursor = await conn.execute(
                "SELECT id, kind, attempts FROM queue_items"
                " WHERE state = 'running' AND claim_until < %s",
                (now,),
            )
            for id, kind, attempts in await cursor.fetchall():
                logger.warning("the worker running item %s (%s) stopped answering", id, kind)
                await _give_back(
                    conn, id, attempts, "the worker stopped answering", works.attempts(kind), now
                )

            cursor = await conn.execute(
                "SELECT id FROM queue_items q"
                " WHERE state = 'pending' AND run_at <= %(now)s AND kind = ANY(%(kinds)s)"
                "   AND NOT (kind = ANY(%(exclusive)s) AND EXISTS ("
                "       SELECT 1 FROM queue_items r WHERE r.state = 'running' AND r.kind = q.kind))"
                "   AND NOT (key IS NOT NULL AND EXISTS ("
                "       SELECT 1 FROM queue_items r"
                "        WHERE r.state = 'running' AND r.kind = q.kind AND r.key = q.key))"
                " ORDER BY run_at, id LIMIT 1",
                {"now": now, "kinds": works.kinds(), "exclusive": works.exclusive()},
            )
            found = await cursor.fetchone()
            if found is None:
                return None
            cursor = await conn.execute(
                "UPDATE queue_items SET state = 'running', attempts = attempts + 1,"
                "   claimed_by = %s, claimed_at = %s, claim_until = %s"
                " WHERE id = %s"
                " RETURNING id, kind, payload, key, run_at, attempts, parent",
                (worker, now, now + timedelta(seconds=LEASE_SECONDS), found[0]),
            )
            row = await cursor.fetchone()
            assert row is not None
            return Item(ItemId(row[0]), row[1], row[2], row[3], row[4], row[5], row[6])

        return await self._database.run(work)

    async def renew(self, item: ItemId, worker: str) -> bool:
        """Move the claim's end on. False when the worker no longer holds the item."""
        until = self._clock() + timedelta(seconds=LEASE_SECONDS)

        async def work(conn: Connection) -> bool:
            cursor = await conn.execute(
                "UPDATE queue_items SET claim_until = %s"
                " WHERE id = %s AND state = 'running' AND claimed_by = %s",
                (until, item, worker),
            )
            return cursor.rowcount == 1

        return await self._database.run(work)

    async def done(self, item: ItemId, worker: str) -> bool:
        """Mark it done. False, and nothing changes, when the worker no longer holds it."""
        now = self._clock()

        async def work(conn: Connection) -> bool:
            cursor = await conn.execute(
                # The error of an earlier try stays: it is what marks the run as not clean.
                "UPDATE queue_items SET state = 'done', finished_at = %s,"
                "   claimed_by = NULL, claim_until = NULL"
                " WHERE id = %s AND state = 'running' AND claimed_by = %s",
                (now, item, worker),
            )
            return cursor.rowcount == 1

        return await self._database.run(work)

    async def failed(self, item: ItemId, worker: str, error: str, limit: int) -> ItemState | None:
        """The handler raised: try again later, or at `limit` attempts keep it as failed.

        Returns the state the item is left in, or None when the worker no
        longer holds it.
        """
        now = self._clock()

        async def work(conn: Connection) -> ItemState | None:
            held = await _held(conn, item, worker)
            if held is None:
                return None
            return await _give_back(conn, item, held, error, limit, now)

        return await self._database.run(work)

    async def release(self, item: ItemId, worker: str) -> None:
        """The worker is stopping with the item unfinished: due now, the attempt not counted."""
        now = self._clock()

        async def work(conn: Connection) -> None:
            held = await _held(conn, item, worker)
            if held is not None:
                await _to_pending(conn, item, now, max(held - 1, 0), None, now)

        await self._database.run(work)

    async def listing(self, limit: int) -> Listing:
        """What is queued, running, failed and otherwise not clean, with the stuck ones marked.

        Stuck: running with a claim that ran out (its worker is gone and no
        other has taken it yet), or pending and more than STUCK_SECONDS past
        its start time (no worker is taking work).
        """
        now = self._clock()

        async def work(conn: Connection) -> Listing:
            async def lines(where: LiteralString, order: LiteralString) -> list[ItemLine]:
                cursor = await conn.execute(
                    f"SELECT {_LINE} FROM queue_items WHERE {where} ORDER BY {order} LIMIT %s",  # noqa: S608
                    (limit,),
                )
                return [_line(row, now) for row in await cursor.fetchall()]

            newest_first = "finished_at DESC, id DESC"
            return Listing(
                queued=await lines("state = 'pending'", "run_at, id"),
                running=await lines("state = 'running'", "claimed_at, id"),
                failed=await lines("state = 'failed'", newest_first),
                unclean=await lines(
                    "state = 'replaced' OR (state = 'done' AND error IS NOT NULL)", newest_first
                ),
            )

        return await self._database.run(work)

    async def tree(self, item: ItemId) -> list[ItemLine]:
        """The item's whole tree: its first ancestor, then all beneath it, parents first."""
        now = self._clock()

        async def work(conn: Connection) -> list[ItemLine]:
            cursor = await conn.execute(
                # A recursive query: the first part is where it starts, the
                # second is the step it repeats until no new row comes.
                "WITH RECURSIVE up AS ("
                "   SELECT id, parent FROM queue_items WHERE id = %s"
                "   UNION ALL"
                "   SELECT q.id, q.parent FROM queue_items q JOIN up ON q.id = up.parent"
                " ), down AS ("
                "   SELECT q.id, 0 AS depth FROM queue_items q"
                "    WHERE q.id = (SELECT id FROM up WHERE parent IS NULL)"
                "   UNION ALL"
                "   SELECT q.id, down.depth + 1 FROM queue_items q JOIN down ON q.parent = down.id"
                " )"
                f" SELECT {_LINE} FROM queue_items JOIN down USING (id) ORDER BY depth, id",  # noqa: S608
                (item,),
            )
            return [_line(row, now) for row in await cursor.fetchall()]

        lines = await self._database.run(work)
        if not lines:
            raise UnknownItem(item)
        return lines

    async def sweep(self) -> int:
        """Remove the items that ran cleanly and finished more than QUEUE_DAYS ago.

        Returns how many were removed. Clean means done with no try that went
        wrong. A failed or replaced item, and one that was done only after an
        error, is never removed here. Nor is an item that still has items
        beneath it, so a tree is kept whole for as long as any part of it is.
        """
        before = self._clock() - timedelta(days=QUEUE_DAYS)

        async def work(conn: Connection) -> int:
            removed = 0
            # A parent can go once its children have, so this is asked again
            # until nothing more goes.
            while True:
                cursor = await conn.execute(
                    "DELETE FROM queue_items q"
                    " WHERE state = 'done' AND error IS NULL AND finished_at < %s"
                    "   AND NOT EXISTS (SELECT 1 FROM queue_items c WHERE c.parent = q.id)",
                    (before,),
                )
                if cursor.rowcount <= 0:
                    return removed
                removed += cursor.rowcount

        return await self._database.run(work)

    def notifications(self) -> AsyncGenerator[None]:
        """Yields whenever something was added to this queue."""
        return self._database.notifications(QUEUE_CHANNEL)


def remove_item(admin: AdminConnection, namespace: Namespace, item: ItemId) -> ItemLine:
    """The owner removes an item that did not run cleanly, having looked at it.

    Run from the command line as the admin, never by the kernel. Only what the
    sweep leaves behind can be removed here: a failed or replaced item, or one
    done after an error. Returns the line of what was removed.
    """
    with admin.connect(DATABASE_PREFIX + namespace) as conn, conn.transaction():
        row = conn.execute(
            f"SELECT {_LINE} FROM queue_items WHERE id = %s FOR UPDATE",  # noqa: S608
            (item,),
        ).fetchone()
        if row is None:
            raise UnknownItem(item)
        line = _line(row, utc_now())
        if line.state in ("pending", "running"):
            raise ItemNotRemovable(f"item {item} is {line.state}: it has not finished")
        if line.state == "done" and line.error is None:
            raise ItemNotRemovable(
                f"item {item} ran cleanly: it goes by itself {QUEUE_DAYS} days after it finished"
            )
        if conn.execute("SELECT 1 FROM queue_items WHERE parent = %s LIMIT 1", (item,)).fetchone():
            raise ItemNotRemovable(f"item {item} still has items beneath it: remove those first")
        conn.execute("DELETE FROM queue_items WHERE id = %s", (item,))
        return line


async def _held(conn: Connection, item: ItemId, worker: str) -> int | None:
    """The item's attempts, with its row locked, when the worker still holds it."""
    cursor = await conn.execute(
        "SELECT attempts FROM queue_items"
        " WHERE id = %s AND state = 'running' AND claimed_by = %s FOR UPDATE",
        (item, worker),
    )
    row = await cursor.fetchone()
    return None if row is None else row[0]


async def _give_back(
    conn: Connection, item: ItemId, attempts: int, error: str, limit: int, now: datetime
) -> ItemState:
    """A try that did not end well: pending again after a wait, or failed for good."""
    if attempts >= limit:
        await conn.execute(
            "UPDATE queue_items SET state = 'failed', finished_at = %s, error = %s,"
            "   claimed_by = NULL, claim_until = NULL"
            " WHERE id = %s",
            (now, error, item),
        )
        return "failed"
    wait = min(BACKOFF_SECONDS * 4 ** max(attempts - 1, 0), BACKOFF_LIMIT_SECONDS)
    return await _to_pending(conn, item, now + timedelta(seconds=wait), attempts, error, now)


async def _to_pending(
    conn: Connection,
    item: ItemId,
    run_at: datetime,
    attempts: int,
    error: str | None,
    now: datetime,
) -> ItemState:
    try:
        # A step back to here, and no further, if the index refuses the row.
        async with conn.transaction():
            await conn.execute(
                "UPDATE queue_items SET state = 'pending', run_at = %s, attempts = %s, error = %s,"
                "   claimed_by = NULL, claim_until = NULL"
                " WHERE id = %s",
                (run_at, attempts, error, item),
            )
        return "pending"
    except UniqueViolation:
        # A newer item of its kind and key is already waiting and will do the work.
        await conn.execute(
            "UPDATE queue_items SET state = 'replaced', finished_at = %s, error = %s,"
            "   claimed_by = NULL, claim_until = NULL"
            " WHERE id = %s",
            (now, error, item),
        )
        return "replaced"


def _line(row: tuple[Any, ...], now: datetime) -> ItemLine:
    state: ItemState = row[3]
    run_at: datetime = row[5]
    claim_until: datetime | None = row[11]
    stuck = (state == "running" and claim_until is not None and claim_until < now) or (
        state == "pending" and run_at < now - timedelta(seconds=STUCK_SECONDS)
    )
    return ItemLine(
        ItemId(row[0]),
        row[1],
        row[2],
        state,
        row[4],
        run_at,
        row[6],
        row[7],
        row[8],
        row[9],
        row[10],
        stuck,
    )


# The kinds of work, and running them


@dataclass(frozen=True)
class Job:
    """What a handler is given: the item, and the queue it came from."""

    namespace: Namespace
    item: Item
    queue: Queue

    async def add(
        self,
        kind: str,
        payload: Payload | None = None,
        *,
        at: datetime | None = None,
        key: str | None = None,
    ) -> ItemId:
        """Add a child: an item recorded as added by this one."""
        return await self.queue.add(kind, payload, at=at, key=key, parent=self.item.id)


Handler = Callable[[Job], Awaitable[None]]


@dataclass(frozen=True)
class Work:
    """What the code says about one kind."""

    handler: Handler
    # At most one item of this kind runs at a time in a namespace.
    exclusive: bool = False
    attempts: int = ATTEMPTS
    # When set, an item of this kind is due every day at this time, UTC.
    daily: time | None = None


class Works:
    """The kinds this kernel knows, each with its handler.

    It is code, so it is the same in every process: a face that adds an item
    and the worker that runs it agree on what the kind means.
    """

    def __init__(self) -> None:
        self._kinds: dict[str, Work] = {}

    def register(
        self,
        kind: str,
        handler: Handler,
        *,
        exclusive: bool = False,
        attempts: int = ATTEMPTS,
        daily: time | None = None,
    ) -> None:
        if kind in self._kinds:
            raise ValueError(f"the kind {kind} already has a handler")
        self._kinds[kind] = Work(handler, exclusive, attempts, daily)

    def kinds(self) -> list[str]:
        return list(self._kinds)

    def exclusive(self) -> list[str]:
        return [kind for kind, work in self._kinds.items() if work.exclusive]

    def daily(self) -> dict[str, time]:
        return {kind: work.daily for kind, work in self._kinds.items() if work.daily is not None}

    def attempts(self, kind: str) -> int:
        """How often an item of the kind is tried. A kind unknown here gets the usual number."""
        return self._kinds[kind].attempts if kind in self._kinds else ATTEMPTS

    async def run(self, queue: Queue, namespace: Namespace, item: Item, worker: str) -> None:
        """Run a claimed item's handler to its end, then say how it went."""
        work = self._kinds[item.kind]
        try:
            await work.handler(Job(namespace, item, queue))
        except asyncio.CancelledError:
            raise
        except Exception as error:
            # Whatever a handler raises is the item's failure, never the worker's.
            state = await queue.failed(item.id, worker, _one_line(error), work.attempts)
            logger.warning(
                "item %s (%s) failed on attempt %s and is now %s: %s",
                item.id,
                item.kind,
                item.attempts,
                state or "another worker's",
                _one_line(error),
            )
        else:
            await queue.done(item.id, worker)

    async def drain(self, queue: Queue, namespace: Namespace, worker: str = "drain") -> int:
        """For tests: run what is due, in this task, one item after another.

        Adds what is scheduled, then claims and runs until nothing is due by
        the queue's clock. Returns how many items it ran. Never sleeps: a test
        that wants a retry or a later start moves the clock and drains again.
        """
        await queue.schedule(self)
        ran = 0
        while (item := await queue.claim(worker, self)) is not None:
            await self.run(queue, namespace, item, worker)
            ran += 1
        return ran


def _one_line(error: BaseException) -> str:
    said = " ".join(str(error).split())
    return f"{type(error).__name__}: {said}" if said else type(error).__name__
