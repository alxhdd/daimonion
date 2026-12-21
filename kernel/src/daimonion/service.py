"""The running kernel put together: open the databases, build the applications, close them again."""

import logging
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import NamedTuple

from starlette.types import ASGIApp

from daimonion.character import CharacterSheets
from daimonion.consolidation import PlainDistiller
from daimonion.kernel import Kernel
from daimonion.owner import OwnerSide, create_owner_app
from daimonion.settings import OWNER_KEY_LENGTH, OWNER_KEY_VARIABLE, Settings
from daimonion.store.database import Database
from daimonion.store.projects import ProjectRegistry
from daimonion.store.setup import Namespace
from daimonion.store.transcripts import Transcripts
from daimonion.tokens import TokenCheck
from daimonion.web import create_app

logger = logging.getLogger(__name__)


class Running(NamedTuple):
    """The two applications of a running kernel. Each is served on a port of its own."""

    agent: ASGIApp  # where outside agents come in, with a machine token
    owner: ASGIApp | None  # where the owner comes in; None when no owner key is set


@asynccontextmanager
async def running_app(settings: Settings) -> AsyncGenerator[Running]:
    """Both applications, with every database open for as long as the block lasts.

    Raises StoreUnavailable, before anything is served, if one cannot be reached.
    """
    async with AsyncExitStack() as opened:

        async def open_database(name: str, conninfo: str) -> Database:
            database = Database(name, conninfo)
            await database.open()
            opened.push_async_callback(database.close)
            return database

        tokens = TokenCheck(await open_database("tokens", settings.tokens_conninfo()))
        # The shared database a second time, under the login that may read and
        # add projects and sessions. The tokens login above can do neither.
        shared = await open_database("registry", settings.registry_conninfo())
        registry = ProjectRegistry(shared)
        databases: dict[Namespace, Database] = {}
        for name in settings.namespace_passwords:
            databases[name] = await open_database(name, settings.namespace_conninfo(name))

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
            # never with the pools above.
            reading: dict[Namespace, Transcripts] = {}
            for name in settings.owner_passwords:
                database = await open_database(f"{name} (owner)", settings.owner_conninfo(name))
                reading[name] = Transcripts(database)
            owner = create_owner_app(OwnerSide(registry, reading), settings.owner_key)

        kernel = Kernel(databases, registry, CharacterSheets(shared), PlainDistiller())
        # Pushed last, so it runs first: the work in the background finishes
        # while the databases are still open.
        opened.push_async_callback(kernel.close)
        kernel.start()
        yield Running(create_app(kernel, tokens), owner)
