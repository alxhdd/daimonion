"""The running kernel put together: open the databases, build the applications, close them again."""

import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from typing import NamedTuple

from starlette.types import ASGIApp

from daimonion.character import CharacterSheets
from daimonion.consolidation import PlainDistiller
from daimonion.kernel import Kernel
from daimonion.owner import OwnerSide, create_owner_app
from daimonion.queue import Queue
from daimonion.settings import OWNER_KEY_LENGTH, OWNER_KEY_VARIABLE, Settings
from daimonion.store.database import Database
from daimonion.store.projects import ProjectRegistry
from daimonion.store.setup import Namespace
from daimonion.store.transcripts import Transcripts
from daimonion.tokens import TokenCheck
from daimonion.web import create_app
from daimonion.worker import POLL_SECONDS, STOP_SECONDS, Worker

logger = logging.getLogger(__name__)


class Running(NamedTuple):
    """The two applications of a running kernel. Each is served on a port of its own."""

    agent: ASGIApp  # where outside agents come in, with a machine token
    owner: ASGIApp | None  # where the owner comes in; None when no owner key is set


class _Opened(NamedTuple):
    kernel: Kernel
    registry: ProjectRegistry
    # Called with a name and a conninfo: opens one more database, closed with the rest.
    open_database: Callable[[str, str], Awaitable[Database]]


@asynccontextmanager
async def _opened(settings: Settings) -> AsyncGenerator[_Opened]:
    """The kernel with its databases open, as the faces and the worker both need it.

    Raises StoreUnavailable, before anything is yielded, if one cannot be reached.
    """
    async with AsyncExitStack() as opened:

        async def open_database(name: str, conninfo: str) -> Database:
            database = Database(name, conninfo)
            await database.open()
            opened.push_async_callback(database.close)
            return database

        # The shared database, under the login that may read and add projects
        # and sessions.
        shared = await open_database("registry", settings.registry_conninfo())
        registry = ProjectRegistry(shared)
        databases: dict[Namespace, Database] = {}
        for name in settings.namespace_passwords:
            databases[name] = await open_database(name, settings.namespace_conninfo(name))
        queues = {name: Queue(database) for name, database in databases.items()}
        kernel = Kernel(databases, registry, CharacterSheets(shared), PlainDistiller(), queues)
        yield _Opened(kernel, registry, open_database)


@asynccontextmanager
async def running_app(settings: Settings) -> AsyncGenerator[Running]:
    """Both applications, with every database open for as long as the block lasts.

    This is the faces process. It runs none of the queue's work: it adds
    items, and the worker (running_worker) runs them.

    Raises StoreUnavailable, before anything is served, if a database cannot be reached.
    """
    async with _opened(settings) as (kernel, registry, open_database):
        # The shared database a second time, under the login that can read the
        # tokens and nothing else.
        tokens = TokenCheck(await open_database("tokens", settings.tokens_conninfo()))

        owner = None
        if settings.owner_key is None:
            # Said once, and the agent side is served alone. Never opened without a key.
            logger.warning(
                "the owner side is not opened: %s is not set, or is shorter than %s characters",
                OWNER_KEY_VARIABLE,
                OWNER_KEY_LENGTH,
            )
        else:
            # Each namespace a second time, under its owner login, which can
            # only read. A request on the owner side is served with these and
            # never with the agent logins' pools.
            reading: dict[Namespace, Transcripts] = {}
            queues: dict[Namespace, Queue] = {}
            for name in settings.owner_passwords:
                database = await open_database(f"{name} (owner)", settings.owner_conninfo(name))
                reading[name] = Transcripts(database)
                queues[name] = Queue(database)
            owner = create_owner_app(OwnerSide(registry, reading, queues), settings.owner_key)

        yield Running(create_app(kernel, tokens), owner)


@asynccontextmanager
async def running_worker(
    settings: Settings, *, poll: float = POLL_SECONDS, stop_seconds: float = STOP_SECONDS
) -> AsyncGenerator[Worker]:
    """A worker for every namespace's queue, ready to run, with its databases open.

    The caller runs it (`await worker.run()`) and stops it (`worker.stop()`).
    The databases are closed after the block, so let `run` return first.
    """
    async with _opened(settings) as (kernel, _, _):
        yield Worker(
            kernel.queues, kernel.works(), kernel.catch_up, poll=poll, stop_seconds=stop_seconds
        )
