"""Creating a namespace: its database, its login, the wall around it, and the migrations.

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

KERNEL_ROLE = "daimonion_kernel"
DATABASE_PREFIX = "daimonion_"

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
            "digits and underscores, starting with a letter"
        )
        self.name = name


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

    def create_namespace(self, name: str, password: LoginPassword) -> NamespaceAccess:
        """Create whatever the namespace still lacks, then apply its migrations.

        Safe to repeat: for a namespace that exists nothing is created again,
        and a call that failed part-way is completed by calling again.

        The login's password is set to the one given on every call. It comes
        from the owner's .env file and is kept nowhere else, so changing it
        there and calling again changes it here.

        The server's own databases, postgres and template1, are left open on
        purpose: they hold nothing, and closing them would lock out other
        roles on a server that is not Daimonion's own.
        """
        namespace = _namespace(name)
        if not password:
            raise ValueError("the login's password must not be empty")
        database = DATABASE_PREFIX + namespace
        login = database

        with self._admin.connect() as conn:
            _close_shared_database(conn)
            if not _role_exists(conn, KERNEL_ROLE):
                conn.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(KERNEL_ROLE)))
            _create_login_if_missing(conn, login)
            _set_password(conn, login, password)
            _create_database_if_missing(conn, database)
            _let_in_only(conn, database, login)

        self.migrate(name)
        return NamespaceAccess(namespace, database, login)

    def migrate(self, name: str) -> list[str]:
        """Apply the namespace migrations not yet applied; return their names in order.

        The namespace's database must exist. A failure stops the run: the
        failed migration leaves no trace, and the ones before it stay.
        """
        database = DATABASE_PREFIX + _namespace(name)

        with self._admin.connect(database) as conn:
            # Held until this connection closes: a second run started at the
            # same moment waits here, then finds everything already applied.
            conn.execute("SELECT pg_advisory_lock(%s)", (_MIGRATION_LOCK,))
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                "  name       text        PRIMARY KEY,"
                "  applied_at timestamptz NOT NULL DEFAULT now()"
                ")"
            )
            done: set[str] = {row[0] for row in conn.execute("SELECT name FROM schema_migrations")}

            applied: list[str] = []
            for migration in _migrations():
                if migration.name in done:
                    continue
                try:
                    # The migration and the record of it are one transaction.
                    # Postgres rolls back table changes too.
                    with conn.transaction():
                        conn.execute(migration.read_bytes())
                        conn.execute(
                            "INSERT INTO schema_migrations (name) VALUES (%s)", (migration.name,)
                        )
                except psycopg.Error as error:
                    raise MigrationFailed(migration.name) from error
                applied.append(migration.name)
            return applied


def _namespace(name: str) -> Namespace:
    if not _NAMESPACE.fullmatch(name):
        raise InvalidNamespaceName(name)
    return Namespace(name)


def _close_shared_database(conn: psycopg.Connection[Any]) -> None:
    # Postgres lets every role connect to every database unless told
    # otherwise. The admin role owns this one, so it keeps its own way in.
    row = conn.execute("SELECT current_database()").fetchone()
    assert row is not None
    conn.execute(
        sql.SQL("REVOKE CONNECT ON DATABASE {} FROM PUBLIC").format(sql.Identifier(row[0]))
    )


def _role_exists(conn: psycopg.Connection[Any], name: str) -> bool:
    found = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone()
    return found is not None


def _create_login_if_missing(conn: psycopg.Connection[Any], login: str) -> None:
    # Made without a password: until one is set, nobody can log in with it.
    if not _role_exists(conn, login):
        conn.execute(
            sql.SQL("CREATE ROLE {} LOGIN IN ROLE {}").format(
                sql.Identifier(login), sql.Identifier(KERNEL_ROLE)
            )
        )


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


def _let_in_only(conn: psycopg.Connection[Any], database: str, login: str) -> None:
    # Everything, not only the right to connect: by default any role may also
    # make temporary tables in a database.
    name = sql.Identifier(database)
    conn.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(name))
    conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(name, sql.Identifier(login)))


def _migrations() -> list[Any]:
    """The namespace migration files, ordered by the number they start with."""
    folder = resources.files("daimonion").joinpath("store", "migrations", "namespace")
    numbered = [
        (int(match.group(1)), f)
        for f in folder.iterdir()
        if (match := _MIGRATION.fullmatch(f.name))
    ]
    return [f for _, f in sorted(numbered, key=lambda pair: pair[0])]
