"""Test connection to Postgres as the admin role and the kernel's namespace setup."""

from collections.abc import Callable
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from daimonion.store.setup import (
    DATABASE_PREFIX,
    AdminConnection,
    EmptyPassword,
    InvalidNamespaceName,
    LoginPassword,
    NamespaceSetup,
)

OWNER = LoginPassword("owner-secret")


def test_admin_connection(admin: AdminConnection) -> None:
    with admin.connect() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT current_database()")
        row = cursor.fetchone()
        assert row is not None
        assert row[0] == "daimonion"


def test_namespace_access(
    namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    name = fresh_namespace()
    namespace = namespace_setup.create_namespace(name, LoginPassword("secret"), OWNER)
    assert namespace.namespace == name
    assert namespace.database == DATABASE_PREFIX + name
    assert namespace.login == DATABASE_PREFIX + name
    assert namespace.owner_login == DATABASE_PREFIX + name + "_owner"


def test_creating_again_changes_nothing(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    name = fresh_namespace()
    first = namespace_setup.create_namespace(name, LoginPassword("secret"), OWNER)
    assert namespace_setup.create_namespace(name, LoginPassword("secret"), OWNER) == first
    assert namespace_setup.migrate(name) == []
    with admin.connect(first.database) as conn:
        assert conn.execute("SELECT name FROM schema_migrations ORDER BY name").fetchall() == [
            ("0001_notes_and_memories.sql",),
            ("0002_projects_and_handovers.sql",),
            ("0003_transcripts.sql",),
            ("0004_queue.sql",),
        ]


def test_the_wall_holds(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    alpha = namespace_setup.create_namespace(fresh_namespace(), LoginPassword("first"), OWNER)
    beta = namespace_setup.create_namespace(fresh_namespace(), LoginPassword("second"), OWNER)

    for closed in (beta.database, "daimonion"):
        with pytest.raises(psycopg.OperationalError, match="permission denied for database"):
            log_in(admin, alpha.login, "first", closed)

    with log_in(admin, alpha.login, "first", alpha.database) as conn:
        conn.execute(
            "INSERT INTO observations (kind, host, machine, body) VALUES ('note', 'h', 'm', 'b')"
        )
        for refused in (
            "UPDATE observations SET body = 'changed'",
            "DELETE FROM observations",
            "UPDATE memories SET body = 'changed'",
            "DELETE FROM memories",
            "CREATE TABLE mine (id int)",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(refused)


def test_the_owner_login_only_reads(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    alpha = namespace_setup.create_namespace(fresh_namespace(), LoginPassword("first"), OWNER)
    beta = namespace_setup.create_namespace(fresh_namespace(), LoginPassword("second"), OWNER)
    with admin.connect(alpha.database) as conn:
        conn.execute(
            "INSERT INTO observations (kind, host, machine, body) VALUES ('note', 'h', 'm', 'b')"
        )

    for closed in (beta.database, "daimonion"):
        with pytest.raises(psycopg.OperationalError, match="permission denied for database"):
            log_in(admin, alpha.owner_login, OWNER, closed)

    with log_in(admin, alpha.owner_login, OWNER, alpha.database) as conn:
        assert conn.execute("SELECT body FROM observations").fetchall() == [("b",)]
        # Every table of the namespace can be read, and none can be changed.
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1"
            )
        ]
        assert "raw_entries" in tables and "outputs" in tables
        for table in tables:
            conn.execute(sql.SQL("SELECT 1 FROM {}").format(sql.Identifier(table)))
        for refused in (
            "INSERT INTO observations (kind, host, machine, body) VALUES ('note', 'h', 'm', 'b')",
            "UPDATE observations SET body = 'changed'",
            "DELETE FROM observations",
            "DELETE FROM outputs",
            "UPDATE raw_entries SET raw = NULL",
            "INSERT INTO output_settings (keep, limit_bytes) VALUES ('none', 0)",
            "CREATE TABLE mine (id int)",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(refused)

    # The agent login is in one group and the owner login in the other.
    with admin.connect() as conn:
        groups = conn.execute(
            "SELECT m.rolname, g.rolname FROM pg_auth_members a"
            "  JOIN pg_roles m ON m.oid = a.member JOIN pg_roles g ON g.oid = a.roleid"
            " WHERE m.rolname = ANY(%s) ORDER BY 1",
            ([alpha.login, alpha.owner_login],),
        ).fetchall()
    assert groups == [(alpha.login, "daimonion_kernel"), (alpha.owner_login, "daimonion_owner")]


def test_a_namespace_from_before_gains_its_owner_login(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    name = fresh_namespace()
    access = namespace_setup.create_namespace(name, LoginPassword("first"), OWNER)
    with admin.connect() as conn:
        conn.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(access.owner_login)))
        conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(access.owner_login)))

    namespace_setup.create_namespace(name, LoginPassword("first"), OWNER)
    with log_in(admin, access.owner_login, OWNER, access.database) as conn:
        conn.execute("SELECT 1 FROM observations")


def test_the_password_follows_the_one_given(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    name = fresh_namespace()
    access = namespace_setup.create_namespace(name, LoginPassword("first"), OWNER)
    namespace_setup.create_namespace(name, LoginPassword("changed"), OWNER)

    log_in(admin, access.login, "changed", access.database).close()
    with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
        log_in(admin, access.login, "first", access.database)


def test_the_shared_logins_see_only_their_own(
    admin: AdminConnection, namespace_setup: NamespaceSetup
) -> None:
    namespace_setup.create_shared_store(LoginPassword("tokens"), LoginPassword("registry"))

    with log_in(admin, "daimonion_registry", "registry", "daimonion") as conn:
        conn.execute("SELECT 1 FROM projects")
        conn.execute("SELECT 1 FROM character_sheets")
        for refused in (
            "SELECT 1 FROM tokens",
            "UPDATE projects SET namespace = 'other'",
            "DELETE FROM sessions",
            "DELETE FROM project_roots",
            "INSERT INTO character_sheets (name, voice, instructions) VALUES ('n', '', '')",
            "CREATE TABLE mine (id int)",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(refused)

    with log_in(admin, "daimonion_tokens", "tokens", "daimonion") as conn:
        conn.execute("SELECT 1 FROM tokens")
        for refused in ("SELECT 1 FROM projects", "SELECT 1 FROM sessions"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(refused)


# The last six would share a login with a role of Daimonion's own.
@pytest.mark.parametrize(
    "name",
    ['Robert"; DROP', "", "1st", "a" * 41, "admin", "kernel", "owner", "tokens", "registry"]
    + ["alpha_owner"],
)
def test_a_bad_name_is_refused(namespace_setup: NamespaceSetup, name: str) -> None:
    with pytest.raises(InvalidNamespaceName):
        namespace_setup.create_namespace(name, LoginPassword("secret"), OWNER)


def test_an_empty_password_is_refused(
    namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    with pytest.raises(EmptyPassword):
        namespace_setup.create_namespace(fresh_namespace(), LoginPassword(""), OWNER)
    with pytest.raises(EmptyPassword):
        namespace_setup.create_namespace(
            fresh_namespace(), LoginPassword("secret"), LoginPassword("")
        )


def log_in(
    admin: AdminConnection, login: str, password: str, database: str
) -> psycopg.Connection[Any]:
    """Connect to the same server as somebody other than the admin role."""
    conninfo = make_conninfo(admin.conninfo, user=login, password=password, dbname=database)
    return psycopg.connect(conninfo, autocommit=True)
