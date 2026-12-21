"""What the kernel reads from its environment. .env.example lists every name."""

import os
from dataclasses import dataclass, field

from psycopg.conninfo import make_conninfo

from daimonion.store.setup import (
    DATABASE_PREFIX,
    OWNER_SUFFIX,
    REGISTRY_LOGIN,
    TOKENS_LOGIN,
    AdminConnection,
    LoginPassword,
    Namespace,
)

# The work namespace joins this list with ticket 41.
NAMESPACES = (Namespace("personal"),)

# The owner side: its port, its key, and where its clients find it.
OWNER_PORT_VARIABLE = "DAIMONION_OWNER_PORT"
OWNER_PORT = 8788
OWNER_KEY_VARIABLE = "DAIMONION_OWNER_KEY"
OWNER_URL_VARIABLE = "DAIMONION_OWNER_URL"
OWNER_URL = "http://127.0.0.1:8788"
# The least an owner key may be, in characters. A shorter one opens nothing.
OWNER_KEY_LENGTH = 32

_ADMIN_LOGIN = "daimonion_admin"
_SHARED_DATABASE = "daimonion"


class MissingSetting(Exception):
    def __init__(self, name: str) -> None:
        super().__init__(f"{name} is not set; .env.example says what it is for")
        self.name = name


@dataclass(frozen=True)
class Settings:
    db_host: str
    db_port: str
    tokens_password: LoginPassword = field(repr=False)
    registry_password: LoginPassword = field(repr=False)
    namespace_passwords: dict[Namespace, LoginPassword] = field(repr=False)
    owner_passwords: dict[Namespace, LoginPassword] = field(repr=False)
    # None when no key is set, or the one set is too short: the owner side
    # then stays closed.
    owner_key: str | None = field(default=None, repr=False)

    def tokens_conninfo(self) -> str:
        return self._conninfo(_SHARED_DATABASE, TOKENS_LOGIN, self.tokens_password)

    def registry_conninfo(self) -> str:
        return self._conninfo(_SHARED_DATABASE, REGISTRY_LOGIN, self.registry_password)

    def namespace_conninfo(self, namespace: Namespace) -> str:
        name = DATABASE_PREFIX + namespace
        return self._conninfo(name, name, self.namespace_passwords[namespace])

    def owner_conninfo(self, namespace: Namespace) -> str:
        """The same database under the namespace's owner login, which can only read."""
        name = DATABASE_PREFIX + namespace
        return self._conninfo(name, name + OWNER_SUFFIX, self.owner_passwords[namespace])

    def _conninfo(self, database: str, login: str, password: str) -> str:
        return make_conninfo(
            host=self.db_host, port=self.db_port, dbname=database, user=login, password=password
        )


def read_settings() -> Settings:
    """What the running kernel needs. The admin password is not part of it."""
    return Settings(
        db_host=_db_host(),
        db_port=_db_port(),
        tokens_password=LoginPassword(_required("DAIMONION_TOKENS_PASSWORD")),
        registry_password=LoginPassword(_required("DAIMONION_REGISTRY_PASSWORD")),
        namespace_passwords={
            name: LoginPassword(_required(f"DAIMONION_{name.upper()}_PASSWORD"))
            for name in NAMESPACES
        },
        owner_passwords={
            name: LoginPassword(_required(f"DAIMONION_{name.upper()}_OWNER_PASSWORD"))
            for name in NAMESPACES
        },
        owner_key=read_owner_key(),
    )


def read_owner_key() -> str | None:
    """The owner key, or None when there is none worth the name."""
    key = os.environ.get(OWNER_KEY_VARIABLE, "").strip()
    return key if len(key) >= OWNER_KEY_LENGTH else None


def read_owner_port() -> int:
    return int(os.environ.get(OWNER_PORT_VARIABLE) or OWNER_PORT)


def read_owner_url() -> str:
    return (os.environ.get(OWNER_URL_VARIABLE) or OWNER_URL).rstrip("/")


def read_admin() -> AdminConnection:
    """The way in for set-up and tokens. The running kernel never calls this."""
    return AdminConnection(
        make_conninfo(
            host=_db_host(),
            port=_db_port(),
            dbname=_SHARED_DATABASE,
            user=_ADMIN_LOGIN,
            password=_required("DAIMONION_ADMIN_PASSWORD"),
        )
    )


def _db_host() -> str:
    return os.environ.get("DAIMONION_DB_HOST") or "127.0.0.1"


def _db_port() -> str:
    return os.environ.get("DAIMONION_DB_PORT") or "5440"


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise MissingSetting(name)
    return value
