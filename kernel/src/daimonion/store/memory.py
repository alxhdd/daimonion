"""The memory of one namespace: what was said, and what is held to be true because of it.

Written from spec/memory.hhhop.

Everything that reads or changes memory goes through MemoryStore, so the rules
live in one place. Nothing here deletes.
"""

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, NewType

from psycopg import errors

from daimonion.store.database import Connection, Database

RECALL_LIMIT = 8

ObservationId = NewType("ObservationId", uuid.UUID)
MemoryId = NewType("MemoryId", uuid.UUID)

MemoryKind = Literal["decision", "proposal", "fact", "preference", "summary"]


@dataclass(frozen=True)
class Origin:
    """Where a piece of text came from. Filled in by the kernel, never by a model."""

    host: str
    machine: str


@dataclass(frozen=True)
class Observation:
    id: ObservationId
    created_at: datetime
    origin: Origin
    body: str


@dataclass(frozen=True)
class Memory:
    id: MemoryId
    created_at: datetime
    kind: MemoryKind
    body: str
    origins: tuple[Origin, ...]


class UnknownObservation(Exception):
    def __init__(self, observation: ObservationId) -> None:
        super().__init__(f"this namespace holds no observation {observation}")
        self.observation = observation


# A memory with the origins of its sources, gathered into one JSON list so that
# a memory resting on several observations is still one row.
_SELECT_MEMORY = """
    SELECT m.id, m.created_at, m.kind, m.body,
           (SELECT json_agg(DISTINCT jsonb_build_object('host', o.host, 'machine', o.machine))
              FROM memory_sources s
              JOIN observations o ON o.id = s.observation_id
             WHERE s.memory_id = m.id)
      FROM memories m
"""

# plainto_tsquery reduces the question to its meaningful words, in their English
# root form, and joins them with "and". One shared word is enough here, so "and"
# becomes "or". A memory is closer the more of those words it holds.
_SEARCH = (
    """
    WITH question AS (
        SELECT replace(plainto_tsquery('english', %(question)s)::text, ' & ', ' | ')::tsquery
                   AS any_word,
               tsvector_to_array(to_tsvector('english', %(question)s)) AS words
    )
    """
    + _SELECT_MEMORY
    + """
     CROSS JOIN question
     WHERE m.status = 'current' AND m.search @@ question.any_word
     ORDER BY (SELECT count(*) FROM unnest(question.words) AS word
                WHERE word = ANY (tsvector_to_array(m.search))) DESC,
              m.id DESC
     LIMIT %(limit)s
    """
)


class MemoryStore:
    """Reads and writes one namespace. An instance can reach no other."""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def record_note(
        self, body: str, origin: Origin, id: ObservationId | None = None
    ) -> Observation:
        """Keep a note exactly as it arrived.

        With an id that is already stored nothing is added, and the stored
        observation is returned: a delivery can be sent again safely.
        """
        observation = id or ObservationId(uuid.uuid7())

        async def work(conn: Connection) -> Observation:
            await conn.execute(
                "INSERT INTO observations (id, kind, host, machine, body)"
                " VALUES (%s, 'note', %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                (observation, origin.host, origin.machine, body),
            )
            cursor = await conn.execute(
                "SELECT id, created_at, host, machine, body FROM observations WHERE id = %s",
                (observation,),
            )
            row = await cursor.fetchone()
            assert row is not None
            return Observation(row[0], row[1], Origin(row[2], row[3]), row[4])

        return await self._database.run(work)

    async def add_memory(
        self, kind: MemoryKind, body: str, sources: Sequence[ObservationId]
    ) -> Memory:
        """Add a memory and its links to what it rests on, together or not at all."""
        if not sources:
            raise ValueError("a memory rests on at least one observation")
        memory = MemoryId(uuid.uuid7())

        async def work(conn: Connection) -> Memory:
            await conn.execute(
                "INSERT INTO memories (id, kind, body) VALUES (%s, %s, %s)"
                " ON CONFLICT (id) DO NOTHING",
                (memory, kind, body),
            )
            for source in sources:
                try:
                    await conn.execute(
                        "INSERT INTO memory_sources (memory_id, observation_id) VALUES (%s, %s)"
                        " ON CONFLICT DO NOTHING",
                        (memory, source),
                    )
                except errors.ForeignKeyViolation as error:
                    raise UnknownObservation(source) from error
            cursor = await conn.execute(_SELECT_MEMORY + " WHERE m.id = %s", (memory,))
            row = await cursor.fetchone()
            assert row is not None
            return _memory(row)

        return await self._database.run(work)

    async def search(self, question: str, limit: int = RECALL_LIMIT) -> list[Memory]:
        """Current memories that share a meaningful word with the question, closest first.

        Nothing close is an empty list, and that is an answer.
        """

        async def work(conn: Connection) -> list[Memory]:
            cursor = await conn.execute(_SEARCH, {"question": question, "limit": limit})
            return [_memory(row) for row in await cursor.fetchall()]

        return await self._database.run(work)


def _memory(row: tuple[Any, ...]) -> Memory:
    id, created_at, kind, body, origins = row
    return Memory(id, created_at, kind, body, tuple(Origin(**origin) for origin in origins))
