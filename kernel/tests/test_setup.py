"""Test connection to Postgres as the admin role and the kernel's namespace setup."""

from collections.abc import Callable
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from daimonion.store.setup import (
    DATABASE_PREFIX,
    AdminConnection,
    EmptyPassword,
    InvalidNamespaceName,
    LoginPassword,
    NamespaceSetup,
)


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
    namespace = namespace_setup.create_namespace(name, LoginPassword("secret"))
    assert namespace.namespace == name
    assert namespace.database == DATABASE_PREFIX + name
    assert namespace.login == DATABASE_PREFIX + name


def test_creating_again_changes_nothing(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    name = fresh_namespace()
    first = namespace_setup.create_namespace(name, LoginPassword("secret"))
    assert namespace_setup.create_namespace(name, LoginPassword("secret")) == first
    assert namespace_setup.migrate(name) == []
    with admin.connect(first.database) as conn:
        assert conn.execute("SELECT name FROM schema_migrations").fetchall() == [
            ("0001_notes_and_memories.sql",)
        ]


def test_the_wall_holds(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    alpha = namespace_setup.create_namespace(fresh_namespace(), LoginPassword("first"))
    beta = namespace_setup.create_namespace(fresh_namespace(), LoginPassword("second"))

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


def test_the_password_follows_the_one_given(
    admin: AdminConnection, namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    name = fresh_namespace()
    access = namespace_setup.create_namespace(name, LoginPassword("first"))
    namespace_setup.create_namespace(name, LoginPassword("changed"))

    log_in(admin, access.login, "changed", access.database).close()
    with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
        log_in(admin, access.login, "first", access.database)


# The last three would share a login with a role of Daimonion's own.
@pytest.mark.parametrize(
    "name", ['Robert"; DROP', "", "1st", "a" * 41, "admin", "kernel", "tokens"]
)
def test_a_bad_name_is_refused(namespace_setup: NamespaceSetup, name: str) -> None:
    with pytest.raises(InvalidNamespaceName):
        namespace_setup.create_namespace(name, LoginPassword("secret"))


def test_an_empty_password_is_refused(
    namespace_setup: NamespaceSetup, fresh_namespace: Callable[[], str]
) -> None:
    with pytest.raises(EmptyPassword):
        namespace_setup.create_namespace(fresh_namespace(), LoginPassword(""))


def log_in(
    admin: AdminConnection, login: str, password: str, database: str
) -> psycopg.Connection[Any]:
    """Connect to the same server as somebody other than the admin role."""
    conninfo = make_conninfo(admin.conninfo, user=login, password=password, dbname=database)
    return psycopg.connect(conninfo, autocommit=True)
