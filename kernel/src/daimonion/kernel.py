"""The kernel itself: what it can do, whichever way it is reached.

The memory tools and the hooks' addresses are the agent side, where outside
agents come in; the owner side (owner.py) is where the owner comes in. Either
works out who is calling, then calls in here.
"""

import logging
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time
from typing import Literal

from daimonion.character import CharacterSheet, CharacterSheets
from daimonion.consolidation import Added, Distiller, NoteConsolidator, Verdict
from daimonion.handover import Handovers, SessionSource
from daimonion.queue import Job, Queue, Works
from daimonion.reading import NoReader, RawEntry
from daimonion.store.database import Connection, Database, StoreUnavailable, storable
from daimonion.store.memory import Memory, MemoryKind, MemoryStore, Observation
from daimonion.store.place import Origin, ProjectId, SessionId
from daimonion.store.projects import (
    Announcement,
    ProjectRegistry,
    UnknownProject,
    UnknownSession,
)
from daimonion.store.setup import Namespace
from daimonion.store.transcripts import Received, Transcripts

logger = logging.getLogger(__name__)

Scope = Literal["general", "project"]

# The kinds of work the kernel puts on its queue.
READ_TRANSCRIPT = "read_transcript"
REFRESH_HANDOVERS = "refresh_handovers"
SWEEP = "sweep"
# When the kernel makes its own removals, every day, UTC.
SWEEP_AT = time(3, 0)


@dataclass(frozen=True)
class Caller:
    """Who is calling and where their words belong.

    The namespace and the origin are never taken from a model. The project
    and the session are the call's place, found by `Kernel.place`.
    """

    namespace: Namespace
    origin: Origin
    project: ProjectId | None = None
    session: SessionId | None = None


class NothingToRemember(ValueError):
    """The text is empty once surrounding whitespace is removed."""


class CannotBeStored(ValueError):
    """The text holds a character the database cannot hold."""


@dataclass(frozen=True)
class Remembered:
    note: Observation
    # None when the note is stored but could not be consolidated.
    verdicts: list[Verdict] | None
    # A project was asked for and the call's place has none.
    no_project: bool = False


@dataclass(frozen=True)
class Handover:
    session: SessionId
    project: ProjectId | None
    # What the host puts in front of the model. May be empty.
    text: str


@dataclass(frozen=True)
class Delivery:
    """What an adapter sends of one session's store: where the session is, and raw entries."""

    report: Announcement
    adapter: str  # the adapter's own version
    entries: tuple[RawEntry, ...]


class Kernel:
    def __init__(
        self,
        databases: Mapping[Namespace, Database],
        registry: ProjectRegistry,
        sheets: CharacterSheets,
        distiller: Distiller,
        queues: Mapping[Namespace, Queue],
    ) -> None:
        self._registry = registry
        self._sheets = sheets
        self._stores = {name: MemoryStore(database) for name, database in databases.items()}
        self._consolidators = {
            name: NoteConsolidator(store, distiller) for name, store in self._stores.items()
        }
        self._handovers = {
            name: Handovers(database, self._stores[name]) for name, database in databases.items()
        }
        self._transcripts = {name: Transcripts(database) for name, database in databases.items()}
        # Work nobody waits for goes onto the namespace's queue. A face only
        # adds to it; the worker process runs what `works` registers.
        self._queues = queues

    @property
    def queues(self) -> Mapping[Namespace, Queue]:
        return self._queues

    def works(self) -> Works:
        """The kinds of work this kernel puts on its queue, each with its handler.

        Every handler is safe to repeat: an item can be run more than once.
        """
        works = Works()
        works.register(READ_TRANSCRIPT, self._read_transcript)
        works.register(REFRESH_HANDOVERS, self._refresh_handovers)
        # One sweep at a time in a namespace, however many workers there are.
        works.register(SWEEP, self._sweep, exclusive=True, daily=SWEEP_AT)
        return works

    async def catch_up(self) -> None:
        """Add a reading for every session with entries still unread.

        Called by a worker as it starts. A kernel updated with a newer reader
        picks up here what the older one could not read.
        """
        for namespace, transcripts in self._transcripts.items():
            for session in await transcripts.unread():
                await self._queues[namespace].add(
                    READ_TRANSCRIPT, {"session": str(session)}, key=str(session)
                )

    async def place(
        self, caller: Caller, session: str | None = None, project: str | None = None
    ) -> Caller | None:
        """The caller with the place its ids name, or None when they name none.

        The ids are what a handover gave the session. An id that is malformed,
        unknown or another namespace's names nothing, and that is not an error.
        """
        if (id := _uuid(session)) is not None:
            try:
                held = await self._registry.session(SessionId(id), [caller.namespace])
            except UnknownSession:
                pass
            else:
                return Caller(caller.namespace, caller.origin, held.project, held.id)
        if (id := _uuid(project)) is not None:
            try:
                known = await self._registry.project(ProjectId(id), [caller.namespace])
            except UnknownProject:
                pass
            else:
                return Caller(caller.namespace, caller.origin, known.id)
        return None

    async def place_at(self, caller: Caller, folder: str | None) -> Caller:
        """The caller with the project its folder belongs to, if the folder is a known one."""
        if folder is None:
            return caller
        project = await self._registry.project_at(caller.origin.machine, folder, [caller.namespace])
        return Caller(caller.namespace, caller.origin, project.id if project else None)

    async def remember(
        self, caller: Caller, text: str, kind: MemoryKind, scope: Scope | None = None
    ) -> Remembered:
        """Store an explicit note, then make it a memory at once.

        These are two steps on purpose. Once the note is stored, nothing that
        goes wrong afterwards can lose the owner's words.

        Left to itself a preference is general, since it is about the owner,
        and anything else belongs to the project it was said in.
        """
        if not text.strip():
            raise NothingToRemember("there is nothing to remember: the text is empty")
        if not storable(text):
            raise CannotBeStored(
                "this text cannot be stored: it holds a NUL or a broken character. "
                "Take that out and try again"
            )
        wanted = scope or ("general" if kind == "preference" else "project")
        project = caller.project if wanted == "project" else None
        no_project = scope == "project" and caller.project is None

        store = self._stores[caller.namespace]
        note = await store.record_note(text, caller.origin, caller.project, caller.session)
        try:
            verdicts = await self._consolidators[caller.namespace].consolidate(note, kind, project)
        except StoreUnavailable:
            logger.exception("note %s is stored but not consolidated", note.id)
            return Remembered(note, None, no_project)
        if any(isinstance(verdict, Added) for verdict in verdicts):
            # Memory changed, so some prepared handovers are stale. They are
            # built again by a worker, while nobody is waiting for one. Should
            # this fail, nothing is lost: a stale handover is built again when
            # it is next asked for.
            try:
                await self._queues[caller.namespace].add(REFRESH_HANDOVERS, key="all")
            except StoreUnavailable:
                logger.warning("the handovers of %s are not built ahead", caller.namespace)
        return Remembered(note, verdicts, no_project)

    async def recall(self, caller: Caller, question: str) -> list[Memory]:
        if not storable(question):
            # Nothing stored can hold such a character, so nothing is close to it.
            return []
        return await self._stores[caller.namespace].search(question)

    async def session_started(
        self, namespace: Namespace, machine: str, report: Announcement, source: SessionSource
    ) -> Handover:
        """A host says a session has started: find its place and hand it what it should know."""
        session = await self._registry.announce(namespace, machine, report)
        handovers = self._handovers[session.namespace]
        if source == "resume" and session.first_seen:
            # Resumed, but the kernel never saw it start: a session from before
            # the adapter was installed, say. It needs its ids and everything else.
            source = "startup"
        memories = await handovers.deliver(session.id, session.project, source)
        if source == "resume":
            # The session still has what it was given; only what is new is sent.
            return Handover(session.id, session.project, memories)
        sheet = await self._sheets.current()
        return Handover(
            session.id,
            session.project,
            _handover_text(session.namespace, session.id, session.project, sheet, memories),
        )

    async def transcript_delivered(
        self, namespace: Namespace, machine: str, delivery: Delivery
    ) -> Received:
        """An adapter sent part of a session's store: put it in the inbox, then read it.

        A session the kernel has never heard of is added here. Storing what
        arrived does not wait for reading it: the reading is put on the queue
        in the same transaction, so there is never one without the other.
        """
        session = await self._registry.announce(namespace, machine, delivery.report)
        queue = self._queues[session.namespace]

        async def read_later(conn: Connection) -> None:
            # Keyed by the session: deliveries that arrive faster than they are
            # read leave one reading waiting, not one each.
            await queue.enqueue(
                conn, READ_TRANSCRIPT, {"session": str(session.id)}, key=str(session.id)
            )

        return await self._transcripts[session.namespace].receive(
            session.id,
            session.project,
            Origin(delivery.report.host, machine),
            session.parent,
            delivery.entries,
            also=read_later,
        )

    # What the worker runs

    async def _read_transcript(self, job: Job) -> None:
        session = SessionId(uuid.UUID(job.item.payload["session"]))
        try:
            await self._transcripts[job.namespace].read_waiting(session)
        except NoReader as error:
            # Trying again would not help: the entries stay in the inbox until
            # a kernel that has a reader starts, and catch_up finds them.
            logger.warning("session %s is not read: %s", session, error)

    async def _refresh_handovers(self, job: Job) -> None:
        await self._handovers[job.namespace].refresh()

    async def _sweep(self, job: Job) -> None:
        """The removals the kernel makes by itself, in the job's namespace."""
        touched = await self._transcripts[job.namespace].sweep(datetime.now(UTC))
        # The queue's own finished items, by the same rule of thirty days.
        touched += await job.queue.sweep()
        if touched:
            logger.info("the sweep of %s emptied or removed %s rows", job.namespace, touched)


def _uuid(text: str | None) -> uuid.UUID | None:
    try:
        return uuid.UUID(text.strip()) if text else None
    except ValueError:
        return None


def _handover_text(
    namespace: Namespace,
    session: SessionId,
    project: ProjectId | None,
    sheet: CharacterSheet | None,
    memories: str,
) -> str:
    """Everything a session is given, in its fixed order."""
    where = (
        f"Project id: {project}."
        if project is not None
        else "It is outside any repository, so only general memories apply."
    )
    parts = [
        f"Daimonion: this session is in the namespace {namespace}. Session id: {session}. {where}\n"
        f'When you call remember, pass session="{session}" so the note is kept in the right place.'
    ]
    # Only the standing instructions, so that the host keeps its own voice.
    if sheet is not None and sheet.instructions:
        parts.append(f"How to work with the owner:\n{sheet.instructions}")
    parts.append(
        f"What Daimonion remembers:\n\n{memories}"
        if memories
        else "Daimonion remembers nothing for this session yet."
    )
    return "\n\n".join(parts)
