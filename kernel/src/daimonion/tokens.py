"""Machine tokens: who may connect, and to which namespaces.

Written from spec/tokens.hhhop.

The owner makes and revokes tokens over the admin connection, from the command
line. The running kernel only checks them, with a login that can do no more.
"""

import hashlib
import secrets
from collections.abc import Sequence
from dataclasses import dataclass

from psycopg import errors

from daimonion.store.database import Connection, Database
from daimonion.store.setup import AdminConnection, Namespace

_PREFIX = "dmn_"


@dataclass(frozen=True)
class Machine:
    name: str
    namespaces: tuple[Namespace, ...]


class MachineHasToken(Exception):
    def __init__(self, machine: str) -> None:
        super().__init__(f"{machine} already has a token in use; revoke it first")
        self.machine = machine


def create_token(admin: AdminConnection, machine: str, namespaces: Sequence[Namespace]) -> str:
    """Make a token for a machine. This is the only time the token itself exists here."""
    token = _PREFIX + secrets.token_urlsafe(32)
    with admin.connect() as conn:
        try:
            conn.execute(
                "INSERT INTO tokens (machine, token_hash, namespaces) VALUES (%s, %s, %s)",
                (machine, _hash(token), list(namespaces)),
            )
        except errors.UniqueViolation as error:
            raise MachineHasToken(machine) from error
    return token


def revoke_token(admin: AdminConnection, machine: str) -> bool:
    """Take the machine's token out of use, from its next request on."""
    with admin.connect() as conn:
        done = conn.execute(
            "UPDATE tokens SET revoked_at = now() WHERE machine = %s AND revoked_at IS NULL",
            (machine,),
        )
        return done.rowcount > 0


class TokenCheck:
    """The running kernel's side: which machine does this token belong to?"""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def machine_for(self, token: str) -> Machine | None:
        """None for a token that is unknown or revoked."""

        async def work(conn: Connection) -> Machine | None:
            cursor = await conn.execute(
                "SELECT machine, namespaces FROM tokens"
                " WHERE token_hash = %s AND revoked_at IS NULL",
                (_hash(token),),
            )
            row = await cursor.fetchone()
            return None if row is None else Machine(row[0], tuple(row[1]))

        return await self._database.run(work)


def _hash(token: str) -> bytes:
    # A plain, fast hash is enough: the token is 256 random bits, so unlike a
    # password there is nothing to guess.
    return hashlib.sha256(token.encode()).digest()
