"""One database as the running kernel reaches it: a pool of connections and one way to use them."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any

import psycopg
from psycopg import sql
from psycopg_pool import AsyncConnectionPool, PoolClosed, PoolTimeout

logger = logging.getLogger(__name__)

type Connection = psycopg.AsyncConnection[Any]

# How long the kernel waits for Postgres when it starts, and for a free
# connection while a host is waiting for an answer.
_OPEN_TIMEOUT = 15.0
_BORROW_TIMEOUT = 5.0
# How long before a lost listening connection is tried again.
_RELISTEN = 5.0


class StoreUnavailable(Exception):
    """The database cannot be reached or refused the statement."""


def storable(text: str) -> bool:
    """Whether Postgres can hold this text at all.

    It cannot hold a NUL character, nor half of a character pair, which JSON
    can carry and UTF-8 cannot. Asked at the door, so that such text is refused
    for what it is and not reported as the database being down.
    """
    try:
        text.encode()
    except UnicodeEncodeError:
        return False
    return "\x00" not in text


class Database:
    """A pool of connections to one database, under that database's own login."""

    def __init__(self, name: str, conninfo: str) -> None:
        self._name = name
        self._conninfo = conninfo
        self._pool: AsyncConnectionPool[Connection] = AsyncConnectionPool(
            conninfo,
            min_size=1,
            max_size=5,
            timeout=_BORROW_TIMEOUT,
            # A connection is tried before it is handed out and replaced if it
            # is dead, so a restart of Postgres mends itself.
            check=AsyncConnectionPool.check_connection,
            open=False,
        )

    async def open(self) -> None:
        """Wait for the first connection. Without one the kernel must not start."""
        await self._pool.open()
        try:
            await self._pool.wait(timeout=_OPEN_TIMEOUT)
        except PoolTimeout as error:
            await self._pool.close()
            raise StoreUnavailable(f"no connection to the database {self._name}") from error
        logger.info("pool opened: %s", self._name)

    async def close(self) -> None:
        await self._pool.close()
        logger.info("pool closed: %s", self._name)

    async def run[T](self, work: Callable[[Connection], Awaitable[T]]) -> T:
        """Do one unit of work in one transaction, and return what it returns.

        Everything in `work` is stored together or, if it raises, not at all.
        When the connection breaks the work is rolled back and done once more
        on another. The break may have come just after Postgres stored it, so
        `work` must be safe to repeat: make the ids before calling, not inside.
        """
        try:
            try:
                return await self._once(work)
            except PoolTimeout, PoolClosed:
                raise
            except psycopg.OperationalError as error:
                logger.warning("connection lost, retrying: %s: %s", self._name, error)
                return await self._once(work)
        except psycopg.Error as error:
            logger.error("statement failed: %s: %s", self._name, error)
            raise StoreUnavailable(f"the database {self._name} did not answer") from error

    async def _once[T](self, work: Callable[[Connection], Awaitable[T]]) -> T:
        # Leaving this block commits, or rolls back if `work` raised.
        async with self._pool.connection() as conn:
            return await work(conn)

    async def notifications(self, channel: str) -> AsyncGenerator[None]:
        """Yield once for every notification on the channel, for as long as it is asked.

        Listening needs a connection that does nothing else, so this one is
        held outside the pool. When it is lost it is opened again, and one
        extra yield is made each time it opens: something may have been sent
        while nobody was listening.
        """
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(
                    self._conninfo, autocommit=True
                ) as conn:
                    await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(channel)))
                    logger.info("listening on %s: %s", channel, self._name)
                    yield
                    async for _ in conn.notifies():
                        yield
            except psycopg.Error as error:
                logger.warning("the listening connection was lost: %s: %s", self._name, error)
            await asyncio.sleep(_RELISTEN)
