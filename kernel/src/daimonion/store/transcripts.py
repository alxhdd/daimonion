"""The transcripts of one namespace: the inbox, the unified transcript, and the tool output.

Written from spec/capture.hhhop.

What a machine sends arrives raw and waits in the inbox. Reading turns it into
the same shape whichever outside agent it came from: turns in order, the
pieces of each turn, tool calls, and tool output stored apart.

A turn, a piece, a call and a result are added and never changed. Only two
things here are ever taken away: the raw text of an entry, once it has been
read and its backup time has passed, and a tool's output, under the owner's
setting. The record of the call stays whatever happens to its output.
"""

import hashlib
import logging
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, NewType

from daimonion.reading import Finding, RawEntry, Reader, reader_for
from daimonion.store.database import Connection, Database, storable
from daimonion.store.memory import ObservationId
from daimonion.store.place import Origin, ProjectId, SessionId
from daimonion.store.setup import DATABASE_PREFIX, AdminConnection, Namespace

logger = logging.getLogger(__name__)

RAW_DAYS = 30  # how long the raw copy of an entry is kept after it was read
OUTPUT_DAYS = 30  # under keep what matters: how long a large output is kept
OUTPUT_LIMIT = 65536  # bytes; the size under which output is always kept, to start with

CallId = NewType("CallId", uuid.UUID)

KeepOutput = Literal["all", "what_matters", "none"]
OutputState = Literal["kept", "discarded", "never_kept", "none"]
PieceKind = Literal["reply", "call", "agent_summary", "notice"]


@dataclass(frozen=True)
class OutputSetting:
    """The owner's setting for tool output in one namespace."""

    keep: KeepOutput = "all"
    limit: int = OUTPUT_LIMIT


@dataclass(frozen=True)
class Received:
    session: SessionId
    stored: int  # entries the kernel did not have
    already: int  # entries it had, which it ignored


@dataclass(frozen=True)
class CallLine:
    """A tool call as a transcript shows it: everything but the output."""

    id: CallId
    tool: str
    input: str
    failed: bool | None  # None while no result has arrived
    size: int | None  # the output's size in bytes, once it is known
    output: OutputState
    # The child session this call started, as the outside agent's store names it.
    child: str | None


@dataclass(frozen=True)
class Piece:
    kind: PieceKind
    said_at: datetime | None
    text: str | None  # for every kind but call
    call: CallLine | None  # for call


@dataclass(frozen=True)
class Turn:
    id: ObservationId
    opened_at: datetime | None  # the outside agent's own time for the message
    arrived_at: datetime  # when the kernel stored it
    from_owner: bool
    message: str
    pieces: tuple[Piece, ...]


@dataclass(frozen=True)
class Output:
    call: CallId
    size: int
    body: str


@dataclass(frozen=True)
class SessionFigures:
    """Worked out when asked and stored nowhere."""

    turns: int = 0
    last_activity: datetime | None = None
    not_understood: int = 0


class UnknownCall(Exception):
    def __init__(self, call: CallId) -> None:
        super().__init__(f"this namespace holds no tool call {call}")
        self.call = call


class OutputNotKept(Exception):
    def __init__(self, call: CallId, state: OutputState) -> None:
        why = {
            "discarded": "it was removed under the namespace's setting for tool output",
            "never_kept": "it arrived while the namespace was set to keep no tool output",
            "none": "no output has arrived for it",
        }
        super().__init__(f"the output of the tool call {call} is not held: {why.get(state, state)}")
        self.call = call
        self.state = state


class _NotYet(Exception):
    """What an entry holds rests on something not read yet. The entry stays waiting."""


def key_of(raw: str) -> str:
    """A raw entry's own id: the SHA-256 of its text, in hexadecimal."""
    return hashlib.sha256(raw.encode()).hexdigest()


def keep(output: str, setting: OutputSetting) -> bool:
    """Whether an arriving output is stored: always, except under keep none."""
    return setting.keep != "none"


class Transcripts:
    """Reads and writes the transcripts of one namespace."""

    def __init__(self, database: Database) -> None:
        self._database = database
        # The sessions being read just now. True once somebody asked again
        # meanwhile: the reading under way then looks once more before it stops.
        self._reading: dict[SessionId, bool] = {}

    async def receive(
        self,
        session: SessionId,
        project: ProjectId | None,
        origin: Origin,
        parent: SessionId | None,
        entries: Sequence[RawEntry],
        also: Callable[[Connection], Awaitable[None]] | None = None,
    ) -> Received:
        """Put raw entries into the inbox, together or not at all.

        An entry whose file and key are already held for the session is
        ignored. `parent` is given for a child session. `also` is run in the
        same transaction: what it stores is stored with the entries or not at
        all.
        """
        rows: list[tuple[Any, ...]] = []
        for entry in entries:
            raw, state, reason = entry.raw, "waiting", None
            if raw is not None and not storable(raw):
                # Kept as a line of the inbox, so that it is counted and seen.
                raw, state = None, "not_understood"
                reason = "it holds a NUL or a broken character, which the database cannot hold"
            rows.append(
                (session, entry.file, entry.position, entry.key, entry.size, raw, state, reason)
            )

        async def work(conn: Connection) -> Received:
            await conn.execute(
                "INSERT INTO captured_sessions (session, project, host, machine, parent)"
                " VALUES (%s, %s, %s, %s, %s) ON CONFLICT (session) DO NOTHING",
                (session, project, origin.host, origin.machine, parent),
            )
            async with conn.cursor() as cursor:
                await cursor.executemany(
                    "INSERT INTO raw_entries"
                    " (session, file, position, key, size, raw, state, reason)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                    " ON CONFLICT (session, file, key) DO NOTHING",
                    rows,
                )
                stored = max(cursor.rowcount, 0)
            if also is not None:
                await also(conn)
            return Received(session, stored, len(rows) - stored)

        return await self._database.run(work)

    async def read_waiting(self, session: SessionId) -> int:
        """Read every waiting entry of a session; return how many were understood.

        Raises NoReader when the kernel has no reader for the session's
        outside agent. Two readings of one session never run at once: a
        second leaves the work to the first, which looks again before it
        stops.
        """
        if session in self._reading:
            self._reading[session] = True
            return 0
        self._reading[session] = False
        understood = 0
        parent = None
        try:
            while True:
                self._reading[session] = False
                read, parent = await self._read_once(session)
                understood += read
                if not self._reading[session]:
                    break
        finally:
            del self._reading[session]
        if parent is not None and understood:
            # A child's large output is put in its parent's folder, and so
            # arrives with the parent, where it waited for this reading.
            await self.read_waiting(parent)
        return understood

    async def _read_once(self, session: SessionId) -> tuple[int, SessionId | None]:
        async def waiting(conn: Connection) -> tuple[Any, list[uuid.UUID]]:
            cursor = await conn.execute(
                "SELECT project, host, machine, parent FROM captured_sessions WHERE session = %s",
                (session,),
            )
            held = await cursor.fetchone()
            # The session's own file first, in the order of its lines, since
            # what the files beside it hold rests on it.
            cursor = await conn.execute(
                "SELECT id FROM raw_entries WHERE session = %s"
                "   AND (state = 'waiting' OR (state = 'not_understood' AND raw IS NOT NULL))"
                " ORDER BY (file <> 'transcript'), file, position, id",
                (session,),
            )
            return held, [row[0] for row in await cursor.fetchall()]

        held, entries = await self._database.run(waiting)
        if held is None or not entries:
            return 0, None
        project, host, machine, parent = held
        reader = reader_for(host)
        setting = await self.setting()
        where = _Where(session, project, Origin(host, machine), parent, setting)
        understood = 0
        for entry in entries:
            understood += await self._read_entry(entry, reader, where)
        return understood, parent

    async def _read_entry(self, id: uuid.UUID, reader: Reader, where: _Where) -> int:
        """Read one entry. What was found and the mark that it was read are stored together."""

        async def work(conn: Connection) -> int:
            cursor = await conn.execute(
                "SELECT file, position, key, raw, size, state FROM raw_entries"
                " WHERE id = %s FOR UPDATE",
                (id,),
            )
            row = await cursor.fetchone()
            if row is None or row[5] == "read":
                return 0
            entry = RawEntry(row[0], row[1], row[2], row[3], row[4])
            try:
                found = reader.read(entry)
                reason = f"the reader for {where.origin.host} does not know its shape"
            except Exception as error:
                # A reader that fails must not lose the entry or stop the rest.
                logger.exception("the reader for %s failed on entry %s", where.origin.host, id)
                found, reason = None, f"the reader failed ({type(error).__name__})"
            if found is not None and not all(_storable(finding) for finding in found):
                found = None
                reason = "it holds a NUL or a broken character, which the database cannot hold"
            if found is None:
                await conn.execute(
                    "UPDATE raw_entries SET state = 'not_understood', reason = %s WHERE id = %s",
                    (reason, id),
                )
                return 0
            try:
                # A step back to here, and no further, when something is missing.
                async with conn.transaction():
                    for part, finding in enumerate(found):
                        await _store(conn, where, id, entry.position, part, finding)
            except _NotYet:
                return 0
            await conn.execute(
                "UPDATE raw_entries SET state = 'read', reason = NULL, read_at = now()"
                " WHERE id = %s",
                (id,),
            )
            return 1

        return await self._database.run(work)

    async def unread(self) -> list[SessionId]:
        """The sessions that hold entries waiting or not understood."""

        async def work(conn: Connection) -> list[SessionId]:
            cursor = await conn.execute(
                "SELECT DISTINCT session FROM raw_entries"
                " WHERE state = 'waiting' OR (state = 'not_understood' AND raw IS NOT NULL)"
            )
            return [row[0] for row in await cursor.fetchall()]

        return await self._database.run(work)

    async def setting(self) -> OutputSetting:
        """The setting in force: the newest one the owner set, or keep all."""

        async def work(conn: Connection) -> OutputSetting:
            cursor = await conn.execute(
                "SELECT keep, limit_bytes FROM output_settings ORDER BY id DESC LIMIT 1"
            )
            row = await cursor.fetchone()
            return OutputSetting() if row is None else OutputSetting(row[0], row[1])

        return await self._database.run(work)

    async def sweep(self, now: datetime) -> int:
        """The removals the kernel makes by itself. Returns how many rows it touched.

        The raw text of an entry read more than RAW_DAYS ago is emptied; its
        key stays, so the entry is still known when it is sent again. An entry
        nobody understood keeps its text. Under keep what matters, an output
        over the limit and older than OUTPUT_DAYS is removed.
        """
        setting = await self.setting()

        async def work(conn: Connection) -> int:
            emptied = await conn.execute(
                "UPDATE raw_entries SET raw = NULL, emptied_at = %s"
                " WHERE state = 'read' AND raw IS NOT NULL AND read_at < %s",
                (now, now - timedelta(days=RAW_DAYS)),
            )
            touched = emptied.rowcount
            if setting.keep == "what_matters":
                removed = await conn.execute(
                    "DELETE FROM outputs WHERE NOT matters AND size > %s AND stored_at < %s",
                    (setting.limit, now - timedelta(days=OUTPUT_DAYS)),
                )
                touched += removed.rowcount
            return touched

        return await self._database.run(work)

    async def turns(self, session: SessionId, start: int, limit: int) -> list[Turn]:
        """A session's turns from `start`, each with its pieces, without any output."""

        async def work(conn: Connection) -> list[Turn]:
            cursor = await conn.execute(
                "SELECT id, said_at, created_at, from_owner, body, place, part FROM observations"
                " WHERE kind = 'turn' AND session = %s ORDER BY place, part, id OFFSET %s LIMIT %s",
                (session, start, limit + 1),
            )
            rows = await cursor.fetchall()
            if not rows:
                return []
            # The turn after the last one asked for only marks where to stop.
            after = (rows[limit][5], rows[limit][6]) if len(rows) > limit else None
            rows = rows[:limit]
            pieces = await _pieces(conn, session, (rows[0][5], rows[0][6]), after)
            starts = [(row[5], row[6]) for row in rows]
            mine: list[list[Piece]] = [[] for _ in rows]
            turn = 0
            for at, piece in pieces:
                while turn + 1 < len(starts) and starts[turn + 1] <= at:
                    turn += 1
                mine[turn].append(piece)
            return [
                Turn(row[0], row[1], row[2], row[3], row[4], tuple(own))
                for row, own in zip(rows, mine, strict=True)
            ]

        return await self._database.run(work)

    async def before(self, session: SessionId) -> list[Piece]:
        """What a session held before its first turn."""

        async def work(conn: Connection) -> list[Piece]:
            cursor = await conn.execute(
                "SELECT place, part FROM observations WHERE kind = 'turn' AND session = %s"
                " ORDER BY place, part, id LIMIT 1",
                (session,),
            )
            first = await cursor.fetchone()
            found = await _pieces(conn, session, None, None if first is None else tuple(first))
            return [piece for _, piece in found]

        return await self._database.run(work)

    async def figures(self, sessions: Sequence[SessionId]) -> dict[SessionId, SessionFigures]:
        """Per session: how many turns, when something last arrived, how many entries nobody read.

        A session that holds nothing has no line in the answer.
        """

        async def work(conn: Connection) -> dict[SessionId, SessionFigures]:
            cursor = await conn.execute(
                "SELECT r.session, max(r.received_at),"
                "       count(*) FILTER (WHERE r.state = 'not_understood'),"
                "       (SELECT count(*) FROM observations o"
                "         WHERE o.kind = 'turn' AND o.session = r.session)"
                "  FROM raw_entries r WHERE r.session = ANY(%s) GROUP BY r.session",
                (list(sessions),),
            )
            return {
                row[0]: SessionFigures(row[3], row[1], row[2]) for row in await cursor.fetchall()
            }

        return await self._database.run(work)

    async def output(self, call: CallId) -> Output:
        """One tool output. UnknownCall, or OutputNotKept saying why there is none."""

        async def work(conn: Connection) -> Output | OutputState | None:
            cursor = await conn.execute(
                "SELECT o.size, o.body, a.stored FROM calls c"
                "  LEFT JOIN outputs o ON o.call = c.id"
                "  LEFT JOIN output_arrivals a ON a.call = c.id WHERE c.id = %s",
                (call,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            if row[1] is not None:
                return Output(call, row[0], row[1])
            return _state(False, row[2])

        found = await self._database.run(work)
        if found is None:
            raise UnknownCall(call)
        if not isinstance(found, Output):
            raise OutputNotKept(call, found)
        return found

    async def started(self, session: SessionId) -> dict[str, CallId]:
        """The child sessions a session's calls started: each child, as the store names it."""

        async def work(conn: Connection) -> dict[str, CallId]:
            cursor = await conn.execute(
                "SELECT child, call FROM child_links WHERE session = %s", (session,)
            )
            return {row[0]: row[1] for row in await cursor.fetchall()}

        return await self._database.run(work)


@dataclass(frozen=True)
class _Where:
    """What a reading knows about the session it reads."""

    session: SessionId
    project: ProjectId | None
    origin: Origin
    parent: SessionId | None
    setting: OutputSetting


def _storable(finding: Finding) -> bool:
    texts = (finding.text, finding.call, finding.tool, finding.input, finding.output)
    return all(storable(text) for text in texts if text is not None)


def _state(held: bool, arrived_stored: bool | None) -> OutputState:
    if held:
        return "kept"
    if arrived_stored is None:
        return "none"
    return "discarded" if arrived_stored else "never_kept"


async def _store(
    conn: Connection, where: _Where, entry: uuid.UUID, place: int, part: int, finding: Finding
) -> None:
    """Add what one finding says. Doing it twice adds nothing twice."""
    kind = finding.kind
    if kind == "opens_turn":
        await conn.execute(
            "INSERT INTO observations (id, kind, host, machine, project, session, body,"
            "                          from_owner, said_at, place, entry, part)"
            " VALUES (%s, 'turn', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (entry, part) WHERE kind = 'turn' DO NOTHING",
            (
                uuid.uuid7(), where.origin.host, where.origin.machine, where.project,
                where.session, finding.text or "",
                # In a child session the message is the parent model's.
                where.parent is None,
                finding.said_at, place, entry, part,
            ),
        )  # fmt: skip
    elif kind in ("reply", "agent_summary", "notice"):
        await _add_piece(conn, where, entry, place, part, kind, finding)
    elif kind == "call":
        assert finding.call is not None
        if await _call(conn, where.session, finding.call) is not None:
            # The same call recorded twice by the outside agent.
            return
        piece = await _add_piece(conn, where, entry, place, part, kind, finding)
        await conn.execute(
            "INSERT INTO calls (id, piece, session, host_call, tool, input)"
            " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (session, host_call) DO NOTHING",
            (uuid.uuid7(), piece, where.session, finding.call, finding.tool, finding.input),
        )
    elif kind == "result":
        assert finding.call is not None
        call = await _call(conn, where.session, finding.call)
        if call is None:
            raise _NotYet
        added = await conn.execute(
            "INSERT INTO results (call, entry, failed, size, awaits) VALUES (%s, %s, %s, %s, %s)"
            " ON CONFLICT (call) DO NOTHING",
            (call, entry, finding.failed is True, finding.size, finding.file),
        )
        if added.rowcount and finding.output:
            await _add_output(conn, where.setting, call, finding.output)
    elif kind == "output":
        assert finding.output is not None
        # The result that waits for this file, in this session or in one of
        # its child sessions, whose large output is put in the parent's folder.
        cursor = await conn.execute(
            "SELECT r.call, EXISTS (SELECT 1 FROM output_arrivals a WHERE a.call = r.call)"
            "  FROM results r JOIN calls c ON c.id = r.call"
            " WHERE r.awaits = %s AND (c.session = %s OR c.session IN"
            "       (SELECT session FROM captured_sessions WHERE parent = %s))",
            (finding.file, where.session, where.session),
        )
        waiting = await cursor.fetchall()
        if not waiting:
            raise _NotYet
        for call, arrived in waiting:
            if not arrived:
                await _add_output(conn, where.setting, call, finding.output)
    elif kind == "starts_child":
        assert finding.call is not None
        call = await _call(conn, where.session, finding.call)
        if call is None:
            raise _NotYet
        await conn.execute(
            "INSERT INTO child_links (session, child, call) VALUES (%s, %s, %s)"
            " ON CONFLICT (session, child) DO NOTHING",
            (where.session, finding.child, call),
        )


async def _add_piece(
    conn: Connection,
    where: _Where,
    entry: uuid.UUID,
    place: int,
    part: int,
    kind: str,
    finding: Finding,
) -> uuid.UUID:
    cursor = await conn.execute(
        "INSERT INTO pieces (id, session, place, entry, part, kind, said_at, body)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (entry, part) DO NOTHING",
        (uuid.uuid7(), where.session, place, entry, part, kind, finding.said_at, finding.text),
    )
    cursor = await conn.execute(
        "SELECT id FROM pieces WHERE entry = %s AND part = %s", (entry, part)
    )
    row = await cursor.fetchone()
    assert row is not None
    return row[0]


async def _add_output(
    conn: Connection, setting: OutputSetting, call: uuid.UUID, output: str
) -> None:
    size = len(output.encode())
    stored = keep(output, setting)
    added = await conn.execute(
        "INSERT INTO output_arrivals (call, size, stored) VALUES (%s, %s, %s)"
        " ON CONFLICT (call) DO NOTHING",
        (call, size, stored),
    )
    if added.rowcount and stored:
        await conn.execute(
            "INSERT INTO outputs (call, size, body) VALUES (%s, %s, %s)"
            " ON CONFLICT (call) DO NOTHING",
            (call, size, output),
        )


async def _call(conn: Connection, session: SessionId, host_call: str) -> uuid.UUID | None:
    cursor = await conn.execute(
        "SELECT id FROM calls WHERE session = %s AND host_call = %s", (session, host_call)
    )
    row = await cursor.fetchone()
    return None if row is None else row[0]


async def _pieces(
    conn: Connection,
    session: SessionId,
    start: tuple[int, int] | None,
    stop: tuple[int, int] | None,
) -> list[tuple[tuple[int, int], Piece]]:
    """The pieces of a session from one place up to another, each with where it is.

    A call's line says everything about its output but the output itself.
    """
    cursor = await conn.execute(
        "SELECT p.place, p.part, p.kind, p.said_at, p.body, c.id, c.tool, c.input,"
        "       r.failed, coalesce(a.size, r.size), o.call IS NOT NULL, a.stored, l.child"
        "  FROM pieces p"
        "  LEFT JOIN calls c ON c.piece = p.id"
        "  LEFT JOIN results r ON r.call = c.id"
        "  LEFT JOIN output_arrivals a ON a.call = c.id"
        "  LEFT JOIN outputs o ON o.call = c.id"
        "  LEFT JOIN child_links l ON l.call = c.id"
        " WHERE p.session = %(session)s"
        "   AND (%(from)s::bigint IS NULL"
        "        OR (p.place, p.part) >= (%(from)s::bigint, %(from_part)s::int))"
        "   AND (%(to)s::bigint IS NULL"
        "        OR (p.place, p.part) < (%(to)s::bigint, %(to_part)s::int))"
        " ORDER BY p.place, p.part, p.id",
        {
            "session": session,
            "from": start[0] if start else None,
            "from_part": start[1] if start else None,
            "to": stop[0] if stop else None,
            "to_part": stop[1] if stop else None,
        },
    )
    found: list[tuple[tuple[int, int], Piece]] = []
    for row in await cursor.fetchall():
        place, part, kind, said_at, body, call, tool, given, failed, size, held, stored, child = row
        line = (
            None
            if call is None
            else CallLine(call, tool, given, failed, size, _state(held, stored), child)
        )
        found.append(((place, part), Piece(kind, said_at, None if line else body, line)))
    return found


# The owner's side of the setting: changed from the command line, over the
# admin connection, as the character sheet is.

_NEWEST_SETTING = "SELECT keep, limit_bytes FROM output_settings ORDER BY id DESC LIMIT 1"


def read_output_setting(admin: AdminConnection, namespace: Namespace) -> OutputSetting:
    """The setting in force in a namespace: keep all, until the owner sets another."""
    with admin.connect(DATABASE_PREFIX + namespace) as conn:
        row = conn.execute(_NEWEST_SETTING).fetchone()
        return OutputSetting() if row is None else OutputSetting(row[0], row[1])


def set_output_setting(
    admin: AdminConnection,
    namespace: Namespace,
    keep: KeepOutput | None = None,
    limit: int | None = None,
) -> OutputSetting:
    """Change the setting. A part left out stays as it was; earlier versions are kept.

    It holds from the next output that arrives and the next sweep. Output
    already stored is not touched by the change itself.
    """
    if limit is not None and limit < 0:
        raise ValueError("the limit is a number of bytes, 0 or more")
    with admin.connect(DATABASE_PREFIX + namespace) as conn:
        row = conn.execute(_NEWEST_SETTING).fetchone()
        held = OutputSetting() if row is None else OutputSetting(row[0], row[1])
        setting = OutputSetting(keep or held.keep, held.limit if limit is None else limit)
        # A new row and never an update: the newest row is the setting.
        conn.execute(
            "INSERT INTO output_settings (keep, limit_bytes) VALUES (%s, %s)",
            (setting.keep, setting.limit),
        )
        return setting
