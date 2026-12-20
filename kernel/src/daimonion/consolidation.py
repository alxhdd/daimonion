"""From a note to a memory. Models propose, the kernel applies.

Written from spec/consolidation.hhhop.
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from daimonion.store.memory import (
    Memory,
    MemoryKind,
    MemoryStore,
    Observation,
    ObservationId,
    UnknownObservation,
)
from daimonion.store.place import ProjectId

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NewMemory:
    """A proposal to add a memory. The only kind of proposal so far."""

    kind: MemoryKind
    body: str
    sources: tuple[ObservationId, ...]
    # The scope asked for: one project, or None for general.
    project: ProjectId | None = None


@dataclass(frozen=True)
class Added:
    memory: Memory


@dataclass(frozen=True)
class Refused:
    reason: str


type Verdict = Added | Refused


class Distiller(Protocol):
    """The model's side: says what should change, and writes nothing."""

    async def distil(
        self,
        note: Observation,
        kind: MemoryKind,
        project: ProjectId | None,
        related: Sequence[Memory],
    ) -> list[NewMemory]: ...


class PlainDistiller:
    """Needs no model: the note becomes one memory, unless the same one is already held."""

    async def distil(
        self,
        note: Observation,
        kind: MemoryKind,
        project: ProjectId | None,
        related: Sequence[Memory],
    ) -> list[NewMemory]:
        body = note.body.strip()
        # The same words kept for another project are another memory.
        if any(
            memory.kind == kind and memory.body == body and memory.project == project
            for memory in related
        ):
            return []
        return [NewMemory(kind, body, (note.id,), project)]


class ProposalGate:
    """The only code that turns a proposal into a write, after checking it."""

    def __init__(self, store: MemoryStore) -> None:
        self._store = store

    async def apply(
        self, proposals: Sequence[NewMemory], given: Sequence[Observation]
    ) -> list[Verdict]:
        """One verdict per proposal, in order. A refused one changes nothing.

        `given` is what the distiller was shown: it may cite nothing else, and
        may file a memory under no project but the one its sources were said in.
        """
        verdicts: list[Verdict] = []
        for proposal in proposals:
            verdict = await self._apply_one(proposal, given)
            if isinstance(verdict, Refused):
                logger.warning("proposal refused: %s", verdict.reason)
            verdicts.append(verdict)
        return verdicts

    async def _apply_one(self, proposal: NewMemory, given: Sequence[Observation]) -> Verdict:
        shown = {observation.id: observation for observation in given}
        if not proposal.sources:
            return Refused("it names no source")
        if not set(proposal.sources) <= set(shown):
            return Refused("it names a source it was not shown")
        body = proposal.body.strip()
        if not body:
            return Refused("it is empty")
        if proposal.project is not None and any(
            shown[source].project != proposal.project for source in proposal.sources
        ):
            return Refused("it names a project that a source of its was not said in")
        try:
            return Added(
                await self._store.add_memory(
                    proposal.kind, body, proposal.sources, proposal.project
                )
            )
        except UnknownObservation as error:
            return Refused(str(error))


class NoteConsolidator:
    """Consolidates one explicit note, at once."""

    def __init__(self, store: MemoryStore, distiller: Distiller) -> None:
        self._store = store
        self._distiller = distiller
        self._gate = ProposalGate(store)

    async def consolidate(
        self, note: Observation, kind: MemoryKind, project: ProjectId | None = None
    ) -> list[Verdict]:
        related = await self._store.search(note.body)
        proposals = await self._distiller.distil(note, kind, project, related)
        return await self._gate.apply(proposals, [note])
