"""The handover: the memories a session is given before the owner types.

Written from spec/handover.hhhop.

A handover is prepared ahead and kept, one per project, so that a session
start only reads. A change to memory marks the prepared ones it touches as
stale. They are built again in the background, and a stale one that is asked
for is built on the spot, so a session is never given an old one.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from daimonion.store.database import Connection, Database
from daimonion.store.memory import HANDOVER_LOCK, Memory, MemoryId, MemoryStore
from daimonion.store.place import ProjectId, SessionId

HANDOVER_WORDS = 2000

# Why the host started the session, in the host's own word.
SessionSource = Literal["startup", "resume", "clear", "compact", "fork"]

# The longest the closing line gets, in words.
_CLOSING_WORDS = 21

# The fixed order, with the heading each kind goes under.
_HEADINGS = {
    "preference": "Preferences",
    "proposal": "Open proposals",
    "decision": "Decisions, newest first",
    "fact": "Facts, newest first",
}


@dataclass(frozen=True)
class Prepared:
    """The memories of one handover, ready to send."""

    project: ProjectId | None
    built_at: datetime
    body: str
    memories: tuple[MemoryId, ...]
    left_out: int


def write_body(memories: Sequence[Memory], limit: int = HANDOVER_WORDS) -> tuple[str, list[Memory]]:
    """The text for these memories, and the ones that fitted into it.

    `memories` come in the fixed order. The text is filled in that order and
    stops at the first memory that would take it past the limit: a later,
    shorter one is not squeezed in, so nothing overtakes what matters more.
    """
    kept = _fitting(memories, limit)
    if len(kept) < len(memories):
        # Something is left out, so the closing line that says so needs room too.
        kept = _fitting(memories, limit - _CLOSING_WORDS)

    lines: list[str] = []
    heading = None
    for memory in kept:
        if _HEADINGS[memory.kind] != heading:
            heading = _HEADINGS[memory.kind]
            lines += ["", f"{heading}:"]
        lines.append(_line(memory))

    left_out = len(memories) - len(kept)
    if left_out:
        cut_short = memories[len(kept)].kind == "preference"
        lines += [
            "",
            ("The preferences alone do not fit here. " if cut_short else "")
            + f"{left_out} more {'memory was' if left_out == 1 else 'memories were'} left out"
            " to keep this short; recall reaches them.",
        ]
    return "\n".join(lines).strip(), kept


def _fitting(memories: Sequence[Memory], limit: int) -> list[Memory]:
    """The memories, from the first, whose lines and headings stay within the limit."""
    kept: list[Memory] = []
    words = 0
    heading = None
    for memory in memories:
        words += len(_line(memory).split())
        if _HEADINGS[memory.kind] != heading:
            heading = _HEADINGS[memory.kind]
            words += len(heading.split())
        if words > limit:
            break
        kept.append(memory)
    return kept


def _line(memory: Memory) -> str:
    return f"- {memory.body} ({memory.created_at.date().isoformat()})"


class Handovers:
    """The handovers of one namespace."""

    def __init__(self, database: Database, store: MemoryStore) -> None:
        self._database = database
        self._store = store

    async def prepared(self, project: ProjectId | None) -> Prepared:
        """The prepared handover of a project, built now if none is held or it is stale."""

        async def work(conn: Connection) -> Prepared:
            held = await _held(conn, project)
            if held is not None:
                return held

            # Alone, until this transaction ends: a build waits for the changes
            # to memory that are under way and holds back new ones. Otherwise a
            # memory added while the build was reading could be missing from a
            # handover that says it is up to date.
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (HANDOVER_LOCK,))
            memories = await self._store.handed_over(project, within=conn)
            body, kept = write_body(memories)
            values = {
                "project": project,
                "body": body,
                "memories": [memory.id for memory in kept],
                "left_out": len(memories) - len(kept),
            }
            replaced = await conn.execute(
                "UPDATE handovers SET built_at = now(), stale = false, body = %(body)s,"
                "       memories = %(memories)s, left_out = %(left_out)s"
                " WHERE project IS NOT DISTINCT FROM %(project)s",
                values,
            )
            if replaced.rowcount == 0:
                await conn.execute(
                    "INSERT INTO handovers (project, body, memories, left_out)"
                    " VALUES (%(project)s, %(body)s, %(memories)s, %(left_out)s)",
                    values,
                )
            built = await _held(conn, project)
            assert built is not None
            return built

        return await self._database.run(work)

    async def refresh(self) -> int:
        """Build every stale prepared handover again. Returns how many."""

        async def stale(conn: Connection) -> list[ProjectId | None]:
            cursor = await conn.execute("SELECT project FROM handovers WHERE stale")
            return [row[0] for row in await cursor.fetchall()]

        projects = await self._database.run(stale)
        for project in projects:
            await self.prepared(project)
        return len(projects)

    async def deliver(
        self, session: SessionId, project: ProjectId | None, source: SessionSource
    ) -> str:
        """The memories part of what a session is given now, recorded as given.

        A resumed session still has what it was given before, so it gets only
        what is new, or nothing. Every other kind of start gets the whole body.
        """
        prepared = await self.prepared(project)
        if source == "resume":
            # Worked out before the unit of work below and not inside it. That
            # work may be done twice when a connection breaks, and the second
            # time would find its own record and conclude nothing is new.
            given = await self.given(session)
            new = await self._store.by_ids(
                [memory for memory in prepared.memories if memory not in given]
            )
            giving = [memory.id for memory in new]
            text = "\n".join(
                ["New in memory since this session was last given it:", *map(_line, new)]
                if new
                else []
            )
        else:
            giving = list(prepared.memories)
            text = prepared.body

        async def work(conn: Connection) -> str:
            # Together with the text, or not at all: the record must not say
            # that a session was given something it never got.
            await conn.execute(
                "INSERT INTO handover_deliveries (session, memory_id)"
                " SELECT %s, unnest(%s::uuid[]) ON CONFLICT DO NOTHING",
                (session, giving),
            )
            return text

        return await self._database.run(work)

    async def given(self, session: SessionId) -> set[MemoryId]:
        """The memories this session has been given so far."""

        async def work(conn: Connection) -> set[MemoryId]:
            cursor = await conn.execute(
                "SELECT memory_id FROM handover_deliveries WHERE session = %s", (session,)
            )
            return {row[0] for row in await cursor.fetchall()}

        return await self._database.run(work)


async def _held(conn: Connection, project: ProjectId | None) -> Prepared | None:
    """The prepared handover held for the project, unless it is stale."""
    cursor = await conn.execute(
        "SELECT project, built_at, body, memories, left_out FROM handovers"
        " WHERE project IS NOT DISTINCT FROM %s AND NOT stale",
        (project,),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return Prepared(row[0], row[1], row[2], tuple(row[3]), row[4])
