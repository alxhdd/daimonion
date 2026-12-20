"""The running kernel put together: open the databases, build the application, close them again."""

from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager

from starlette.types import ASGIApp

from daimonion.character import CharacterSheets
from daimonion.consolidation import PlainDistiller
from daimonion.kernel import Kernel
from daimonion.settings import Settings
from daimonion.store.database import Database
from daimonion.store.projects import ProjectRegistry
from daimonion.store.setup import Namespace
from daimonion.tokens import TokenCheck
from daimonion.web import create_app


@asynccontextmanager
async def running_app(settings: Settings) -> AsyncGenerator[ASGIApp]:
    """The application, with every database open for as long as the block lasts.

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
        registry = await open_database("registry", settings.registry_conninfo())
        databases: dict[Namespace, Database] = {}
        for name in settings.namespace_passwords:
            databases[name] = await open_database(name, settings.namespace_conninfo(name))
        kernel = Kernel(
            databases, ProjectRegistry(registry), CharacterSheets(registry), PlainDistiller()
        )
        # Pushed last, so it runs first: the work in the background finishes
        # while the databases are still open.
        opened.push_async_callback(kernel.close)
        yield create_app(kernel, tokens)
