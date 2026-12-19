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
from daimonion.store.place import Origin, ProjectId, SessionId

RECALL_LIMIT = 8

ObservationId = NewType("ObservationId", uuid.UUID)
MemoryId = NewType("MemoryId", uuid.UUID)

MemoryKind = Literal["decision", "proposal", "fact", "preference", "summary"]


# Held by every change to memory, and alone by a handover being built, so the
# two never overlap. Any number will do, as long as both ask for the same one.
HANDOVER_LOCK = 0x48414E44


@dataclass(frozen=True)
class Observation:
    id: ObservationId
    created_at: datetime
    origin: Origin
    # Where it was said. None outside any repository, or when that is not known.
    project: ProjectId | None
    session: SessionId | None
    body: str


@dataclass(frozen=True)
class Memory:
    id: MemoryId
    created_at: datetime
    kind: MemoryKind
    body: str
    # Its scope: one project, or None for general.
    project: ProjectId | None
    origins: tuple[Origin, ...]


class UnknownObservation(Exception):
    def __init__(self, observation: ObservationId) -> None:
        super().__init__(f"this namespace holds no observation {observation}")
        self.observation = observation


# A memory with the origins of its sources, gathered into one JSON list so that
# a memory resting on several observations is still one row.
_SELECT_MEMORY = """
    SELECT m.id, m.created_at, m.kind, m.body, m.project,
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
        self,
        body: str,
        origin: Origin,
        project: ProjectId | None = None,
        session: SessionId | None = None,
        id: ObservationId | None = None,
    ) -> Observation:
        """Keep a note exactly as it arrived.

        With an id that is already stored nothing is added, and the stored
        observation is returned: a delivery can be sent again safely.
        """
        observation = id or ObservationId(uuid.uuid7())

        async def work(conn: Connection) -> Observation:
            await conn.execute(
                "INSERT INTO observations (id, kind, host, machine, project, session, body)"
                " VALUES (%s, 'note', %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                (observation, origin.host, origin.machine, project, session, body),
            )
            cursor = await conn.execute(
                "SELECT id, created_at, host, machine, project, session, body"
                "  FROM observations WHERE id = %s",
                (observation,),
            )
            row = await cursor.fetchone()
            assert row is not None
            return Observation(row[0], row[1], Origin(row[2], row[3]), row[4], row[5], row[6])

        return await self._database.run(work)

    async def add_memory(
        self,
        kind: MemoryKind,
        body: str,
        sources: Sequence[ObservationId],
        project: ProjectId | None = None,
    ) -> Memory:
        """Add a memory and its links to what it rests on, together or not at all.

        Without a project the memory is general. The handovers it belongs in
        are marked stale in the same transaction, so none can go on saying it
        is up to date.
        """
        if not sources:
            raise ValueError("a memory rests on at least one observation")
        memory = MemoryId(uuid.uuid7())

        async def work(conn: Connection) -> Memory:
            # Shared: changes to memory do not wait for each other, only for a
            # handover that is being built just now.
            await conn.execute("SELECT pg_advisory_xact_lock_shared(%s)", (HANDOVER_LOCK,))
            await conn.execute(
                "INSERT INTO memories (id, kind, body, project) VALUES (%s, %s, %s, %s)"
                " ON CONFLICT (id) DO NOTHING",
                (memory, kind, body, project),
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
            # A general memory is in every handover; a project's, in its own.
            await conn.execute(
                "UPDATE handovers SET stale = true"
                " WHERE NOT stale AND (%(project)s::uuid IS NULL OR project = %(project)s)",
                {"project": project},
            )
            cursor = await conn.execute(_SELECT_MEMORY + " WHERE m.id = %s", (memory,))
            row = await cursor.fetchone()
            assert row is not None
            return _memory(row)

        return await self._database.run(work)

    async def handed_over(
        self, project: ProjectId | None, within: Connection | None = None
    ) -> list[Memory]:
        """What a handover may hold: the current general memories and the project's own.

        Summaries are left out. Ordered as a handover wants them: preferences,
        proposals, decisions, facts, and within each the newest first.

        `within` is a unit of work already under way: given one, the memories
        are read as part of it and not on a connection of their own.
        """

        async def work(conn: Connection) -> list[Memory]:
            cursor = await conn.execute(
                _SELECT_MEMORY + " WHERE m.status = 'current' AND m.kind <> 'summary'"
                "     AND (m.project IS NULL OR m.project = %s)"
                " ORDER BY array_position(ARRAY['preference', 'proposal', 'decision', 'fact'],"
                "                         m.kind), m.id DESC",
                (project,),
            )
            return [_memory(row) for row in await cursor.fetchall()]

        return await (work(within) if within is not None else self._database.run(work))

    async def by_ids(
        self, memories: Sequence[MemoryId], within: Connection | None = None
    ) -> list[Memory]:
        """The current ones among the memories named, in the order named."""

        async def work(conn: Connection) -> list[Memory]:
            cursor = await conn.execute(
                _SELECT_MEMORY + " WHERE m.status = 'current' AND m.id = ANY(%s)",
                (list(memories),),
            )
            found = {memory.id: memory for memory in map(_memory, await cursor.fetchall())}
            return [found[id] for id in memories if id in found]

        return await (work(within) if within is not None else self._database.run(work))

    async def search(self, question: str, limit: int = RECALL_LIMIT) -> list[Memory]:
        """Current memories that share a meaningful word with the question, closest first.

        Nothing close is an empty list, and that is an answer.
        """

        async def work(conn: Connection) -> list[Memory]:
            cursor = await conn.execute(_SEARCH, {"question": question, "limit": limit})
            return [_memory(row) for row in await cursor.fetchall()]

        return await self._database.run(work)


def _memory(row: tuple[Any, ...]) -> Memory:
    id, created_at, kind, body, project, origins = row
    return Memory(
        id, created_at, kind, body, project, tuple(Origin(**origin) for origin in origins)
    )
