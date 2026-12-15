"""Provides fixtures for tests with real Postgres."""

import os

import pytest
from psycopg.conninfo import make_conninfo

from daimonion.store.setup import AdminConnection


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

    return AdminConnection(conninfo)
