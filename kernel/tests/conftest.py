"""Provides fixtures for tests with real Postgres."""

import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator

import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from daimonion.settings import Settings
from daimonion.store.database import Database
from daimonion.store.setup import (
    DATABASE_PREFIX,
    OWNER_SUFFIX,
    AdminConnection,
    LoginPassword,
    Namespace,
    NamespaceSetup,
)
from daimonion.tokens import create_token

# Long enough to open the owner side, and nothing like a machine's token.
OWNER_KEY = "owner-key-for-the-tests-0123456789abcdef"


@pytest.fixture(scope="session")
def admin() -> AdminConnection:
    password = os.environ.get("DAIMONION_ADMIN_PASSWORD")
    if password is None:
        pytest.fail("Start a check instance and export the variable DAIMONION_ADMIN_PASSWORD")

    conninfo = make_conninfo(
        host="127.0.0.1",
        port=os.environ.get("DAIMONION_DB_PORT", "5440"),
        dbname="daimonion",
        user="daimonion_admin",
        password=password,
    )

    connection = AdminConnection(conninfo)
    with connection.connect() as conn:
        # The tests set the passwords of the shared database's logins, which would
        # lock a real kernel out. A real instance is known by its personal namespace.
        if conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = 'daimonion_personal'"
        ).fetchone():
            pytest.fail("This server holds a real instance. Run the tests against a check instance")
    return connection


@pytest.fixture
def namespace_setup(admin: AdminConnection) -> NamespaceSetup:
    return NamespaceSetup(admin)


@pytest.fixture
def fresh_namespace(admin: AdminConnection) -> Iterator[Callable[[], str]]:
    namespaces: list[str] = []

    def _fresh_namespace() -> str:
        namespace = "t_" + uuid.uuid4().hex[:8]
        namespaces.append(namespace)
        return namespace

    yield _fresh_namespace

    with admin.connect() as conn:
        # What the namespaces left in the shared database, if it has been set up.
        if conn.execute("SELECT to_regclass('sessions')").fetchone() != (None,):
            for table in ("sessions", "project_remotes"):
                conn.execute(
                    sql.SQL("DELETE FROM {} WHERE namespace = ANY(%s)").format(
                        sql.Identifier(table)
                    ),
                    (namespaces,),
                )
            conn.execute(
                "DELETE FROM project_roots WHERE project_id IN"
                " (SELECT id FROM projects WHERE namespace = ANY(%s))",
                (namespaces,),
            )
            conn.execute("DELETE FROM projects WHERE namespace = ANY(%s)", (namespaces,))
        for namespace in namespaces:
            database = DATABASE_PREFIX + namespace
            login = database
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(database))
            )
            for role in (login, login + OWNER_SUFFIX):
                conn.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))


@pytest.fixture
def anyio_backend() -> str:
    """Run the tests marked anyio on asyncio, which is what the kernel runs on."""
    return "asyncio"


@pytest.fixture
def settings(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> Settings:
    """Settings for a kernel with one fresh namespace, set up and ready."""
    password = LoginPassword("secret")
    namespace_setup.create_shared_store(password, password)
    namespace = namespace_setup.create_namespace(fresh_namespace(), password, password).namespace
    server = conninfo_to_dict(admin.conninfo)
    return Settings(
        db_host=str(server["host"]),
        db_port=str(server["port"]),
        tokens_password=password,
        registry_password=password,
        namespace_passwords={namespace: password},
        owner_passwords={namespace: password},
        owner_key=OWNER_KEY,
    )


@pytest.fixture
def namespace(settings: Settings) -> Namespace:
    """The one namespace of `settings`."""
    return next(iter(settings.namespace_passwords))


@pytest.fixture
async def database(settings: Settings, namespace: Namespace) -> AsyncIterator[Database]:
    """That namespace's database, reached as the kernel reaches it."""
    database = Database(namespace, settings.namespace_conninfo(namespace))
    await database.open()
    yield database
    await database.close()


@pytest.fixture
async def registry(settings: Settings) -> AsyncIterator[Database]:
    """The shared database, reached as the kernel reaches its projects and sessions."""
    database = Database("registry", settings.registry_conninfo())
    await database.open()
    yield database
    await database.close()


@pytest.fixture
def fresh_token(
    admin: AdminConnection, namespace: Namespace
) -> Iterator[Callable[[], tuple[str, str]]]:
    """Makes a machine with a token for the namespace; both are removed afterwards."""
    machines: list[str] = []

    def _fresh_token() -> tuple[str, str]:
        machine = "test-" + uuid.uuid4().hex[:8]
        machines.append(machine)
        return machine, create_token(admin, machine, [namespace])

    yield _fresh_token

    with admin.connect() as conn:
        conn.execute("DELETE FROM tokens WHERE machine = ANY(%s)", (machines,))
