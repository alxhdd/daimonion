"""Set-up: each namespace's database, login, wall and migrations, and the shared database.

Written from spec/setup.hhhop.

Run at set-up by the owner, never on a model's request. Nothing in this file
drops a database, a login or a table.
"""

import re
from dataclasses import dataclass, field
from importlib import resources
from typing import Any, NewType

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

# The group of the agent logins, which serve the agent side, and the group of
# the owner logins, which serve the owner side. No login is in both.
KERNEL_ROLE = "daimonion_kernel"
OWNER_ROLE = "daimonion_owner"
# An owner login is its namespace's login followed by this.
OWNER_SUFFIX = "_owner"
DATABASE_PREFIX = "daimonion_"
TOKENS_LOGIN = "daimonion_tokens"
REGISTRY_LOGIN = "daimonion_registry"

# A namespace's login is the prefix and its name, so one with any of these names
# would take over a role of Daimonion's own: the admin, a group or the two above.
_RESERVED = {"admin", "kernel", "owner", "tokens", "registry"}

Namespace = NewType("Namespace", str)
LoginPassword = NewType("LoginPassword", str)

_NAMESPACE = re.compile(r"[a-z][a-z0-9_]{0,39}")
_MIGRATION = re.compile(r"(\d+)_.*\.sql")

# Any number will do, as long as every migration run asks for the same one.
_MIGRATION_LOCK = 0x4441494D


class InvalidNamespaceName(ValueError):
    def __init__(self, name: str) -> None:
        super().__init__(
            f"{name!r} is not a namespace name: use 1 to 40 lower-case letters, "
            f"digits and underscores, starting with a letter, not ending in {OWNER_SUFFIX}, "
            "and none of " + ", ".join(sorted(_RESERVED))
        )
        self.name = name


class EmptyPassword(ValueError):
    def __init__(self, login: str) -> None:
        super().__init__(f"the password for the login {login} must not be empty")
        self.login = login


class SetupFailed(Exception):
    """Postgres refused a step part-way. Calling again completes the set-up."""


class MigrationFailed(Exception):
    def __init__(self, migration: str) -> None:
        super().__init__(f"migration {migration} failed and was rolled back")
        self.migration = migration


class DatabaseUnavailable(Exception):
    """The Postgres server cannot be reached as the admin role."""


@dataclass(frozen=True)
class NamespaceAccess:
    namespace: Namespace
    database: str
    login: str
    owner_login: str


@dataclass(frozen=True)
class AdminConnection:
    """The way into the Postgres server as the admin role of compose.yaml.

    The admin role owns every table and runs migrations. The kernel never
    serves a request over it. The database named in `conninfo` is the shared
    database, where tokens and the list of projects live.
    """

    conninfo: str = field(repr=False)

    def connect(self, database: str | None = None) -> psycopg.Connection[Any]:
        """Open a connection, to the named database or else to the shared one.

        Each statement is sent on its own: CREATE DATABASE refuses to run
        inside a transaction, and migrations open theirs explicitly.
        """
        conninfo = self.conninfo
        if database is not None:
            conninfo = make_conninfo(conninfo, dbname=database)
        try:
            return psycopg.connect(conninfo, autocommit=True)
        except psycopg.OperationalError as error:
            raise DatabaseUnavailable(str(error).strip()) from error


class NamespaceSetup:
    """Makes a namespace ready for the kernel, and brings an existing one up to date."""

    def __init__(self, admin: AdminConnection) -> None:
        self._admin = admin

    def create_shared_store(self, tokens: LoginPassword, registry: LoginPassword) -> None:
        """Make the shared database ready: its tables and its two logins.

        The tokens login can read the tokens and change nothing. The registry
        login can read and add projects and sessions, and read the character
        sheet. Neither can read what the other reads.

        Safe to repeat, like create_namespace.
        """
        logins = {TOKENS_LOGIN: tokens, REGISTRY_LOGIN: registry}
        for login, password in logins.items():
            if not password:
                raise EmptyPassword(login)
        with self._admin.connect() as conn:
            try:
                shared = _close_shared_database(conn)
                for login, password in logins.items():
                    _create_login_if_missing(conn, login)
                    _set_password(conn, login, password)
                    _let_in(conn, shared, login)
            except psycopg.Error as error:
                raise SetupFailed(str(error).strip()) from error
            # After the logins: the migrations name both in their grants.
            _apply_migrations(conn, "shared")

    def create_namespace(
        self, name: str, password: LoginPassword, owner_password: LoginPassword
    ) -> NamespaceAccess:
        """Create whatever the namespace still lacks, then apply its migrations.

        Safe to repeat: for a namespace that exists nothing is created again,
        and a call that failed part-way is completed by calling again. A
        namespace made before there were owner logins gains its own.

        A namespace has two logins. The agent login serves the agent side and
        holds what the migrations grant to KERNEL_ROLE. The owner login serves
        the owner side and holds what they grant to OWNER_ROLE: reading.

        Each login's password is set to the one given for it on every call.
        They come from the owner's .env file and are kept nowhere else, so
        changing one there and calling again changes it here.

        The server's own databases, postgres and template1, are left open on
        purpose: they hold nothing, and closing them would lock out other
        roles on a server that is not Daimonion's own.
        """
        namespace = _namespace(name)
        database = DATABASE_PREFIX + namespace
        login = database
        owner_login = login + OWNER_SUFFIX
        if not password:
            raise EmptyPassword(login)
        if not owner_password:
            raise EmptyPassword(owner_login)

        with self._admin.connect() as conn:
            try:
                _close_shared_database(conn)
                _create_group_if_missing(conn, KERNEL_ROLE)
                _create_login_if_missing(conn, login, member_of=KERNEL_ROLE)
                _set_password(conn, login, password)
                _create_database_if_missing(conn, database)
                _create_group_if_missing(conn, OWNER_ROLE)
                _create_login_if_missing(conn, owner_login, member_of=OWNER_ROLE)
                _set_password(conn, owner_login, owner_password)
                _close(conn, database)
                _let_in(conn, database, login)
                _let_in(conn, database, owner_login)
            except psycopg.Error as error:
                raise SetupFailed(str(error).strip()) from error

        self.migrate(name)
        return NamespaceAccess(namespace, database, login, owner_login)

    def migrate(self, name: str) -> list[str]:
        """Apply the namespace migrations not yet applied; return their names in order.

        The namespace's database must exist. A failure stops the run: the
        failed migration leaves no trace, and the ones before it stay.
        """
        database = DATABASE_PREFIX + _namespace(name)

        with self._admin.connect(database) as conn:
            return _apply_migrations(conn, "namespace")


def _apply_migrations(conn: psycopg.Connection[Any], folder: str) -> list[str]:
    """Apply the folder's migrations not yet applied to the connected database."""
    # Held until this connection closes: a second run started at the same
    # moment waits here, then finds everything already applied.
    conn.execute("SELECT pg_advisory_lock(%s)", (_MIGRATION_LOCK,))
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "  name       text        PRIMARY KEY,"
        "  applied_at timestamptz NOT NULL DEFAULT now()"
        ")"
    )
    done: set[str] = {row[0] for row in conn.execute("SELECT name FROM schema_migrations")}

    applied: list[str] = []
    for migration in _migrations(folder):
        if migration.name in done:
            continue
        try:
            # The migration and the record of it are one transaction.
            # Postgres rolls back table changes too.
            with conn.transaction():
                conn.execute(migration.read_bytes())
                conn.execute("INSERT INTO schema_migrations (name) VALUES (%s)", (migration.name,))
        except psycopg.Error as error:
            raise MigrationFailed(migration.name) from error
        applied.append(migration.name)
    return applied


def _namespace(name: str) -> Namespace:
    # A name ending in the suffix would have another namespace's owner login as its own.
    if not _NAMESPACE.fullmatch(name) or name in _RESERVED or name.endswith(OWNER_SUFFIX):
        raise InvalidNamespaceName(name)
    return Namespace(name)


def _close_shared_database(conn: psycopg.Connection[Any]) -> str:
    """Close the database the admin connection opens on, and return its name."""
    row = conn.execute("SELECT current_database()").fetchone()
    assert row is not None
    _close(conn, row[0])
    return row[0]


def _close(conn: psycopg.Connection[Any], database: str) -> None:
    # Postgres lets every role connect to every database unless told otherwise,
    # and make temporary tables there. The owner, the admin role, keeps its way in.
    conn.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(database)))


def _let_in(conn: psycopg.Connection[Any], database: str, login: str) -> None:
    conn.execute(
        sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
            sql.Identifier(database), sql.Identifier(login)
        )
    )


def _role_exists(conn: psycopg.Connection[Any], name: str) -> bool:
    found = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone()
    return found is not None


def _create_group_if_missing(conn: psycopg.Connection[Any], name: str) -> None:
    if not _role_exists(conn, name):
        conn.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(name)))


def _create_login_if_missing(
    conn: psycopg.Connection[Any], login: str, member_of: str | None = None
) -> None:
    # Made without a password: until one is set, nobody can log in with it.
    if _role_exists(conn, login):
        return
    create = sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(login))
    if member_of is not None:
        # One statement, so there is never a login that is not yet a member.
        create += sql.SQL(" IN ROLE {}").format(sql.Identifier(member_of))
    conn.execute(create)


def _set_password(conn: psycopg.Connection[Any], login: str, password: LoginPassword) -> None:
    # Hashed here, the way the server would hash it, so the statement carries
    # no password in the clear and none can end up in the server's log.
    hashed = conn.pgconn.encrypt_password(password.encode(), login.encode()).decode()
    # A password cannot be sent as a query parameter in ALTER ROLE, so the
    # driver quotes the hash into the statement.
    conn.execute(
        sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(login), sql.Literal(hashed))
    )


def _create_database_if_missing(conn: psycopg.Connection[Any], database: str) -> None:
    found = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,)).fetchone()
    if found is None:
        # Owned by the admin role, since that is who is connected.
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))


def _migrations(folder: str) -> list[Any]:
    """The folder's migration files, ordered by the number they start with."""
    files = resources.files("daimonion").joinpath("store", "migrations", folder)
    numbered = [
        (int(match.group(1)), f) for f in files.iterdir() if (match := _MIGRATION.fullmatch(f.name))
    ]
    return [f for _, f in sorted(numbered, key=lambda pair: pair[0])]
