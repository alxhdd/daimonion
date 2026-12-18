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

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NewMemory:
    """A proposal to add a memory. The only kind of proposal so far."""

    kind: MemoryKind
    body: str
    sources: tuple[ObservationId, ...]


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
        self, note: Observation, kind: MemoryKind, related: Sequence[Memory]
    ) -> list[NewMemory]: ...


class PlainDistiller:
    """Needs no model: the note becomes one memory, unless the same one is already held."""

    async def distil(
        self, note: Observation, kind: MemoryKind, related: Sequence[Memory]
    ) -> list[NewMemory]:
        body = note.body.strip()
        if any(memory.kind == kind and memory.body == body for memory in related):
            return []
        return [NewMemory(kind, body, (note.id,))]


class ProposalGate:
    """The only code that turns a proposal into a write, after checking it."""

    def __init__(self, store: MemoryStore) -> None:
        self._store = store

    async def apply(
        self, proposals: Sequence[NewMemory], given: Sequence[ObservationId]
    ) -> list[Verdict]:
        """One verdict per proposal, in order. A refused one changes nothing.

        `given` is what the distiller was shown: it may cite nothing else.
        """
        verdicts: list[Verdict] = []
        for proposal in proposals:
            verdict = await self._apply_one(proposal, given)
            if isinstance(verdict, Refused):
                logger.warning("proposal refused: %s", verdict.reason)
            verdicts.append(verdict)
        return verdicts

    async def _apply_one(self, proposal: NewMemory, given: Sequence[ObservationId]) -> Verdict:
        if not proposal.sources:
            return Refused("it names no source")
        if not set(proposal.sources) <= set(given):
            return Refused("it names a source it was not shown")
        body = proposal.body.strip()
        if not body:
            return Refused("it is empty")
        try:
            return Added(await self._store.add_memory(proposal.kind, body, proposal.sources))
        except UnknownObservation as error:
            return Refused(str(error))


class NoteConsolidator:
    """Consolidates one explicit note, at once."""

    def __init__(self, store: MemoryStore, distiller: Distiller) -> None:
        self._store = store
        self._distiller = distiller
        self._gate = ProposalGate(store)

    async def consolidate(self, note: Observation, kind: MemoryKind) -> list[Verdict]:
        related = await self._store.search(note.body)
        proposals = await self._distiller.distil(note, kind, related)
        return await self._gate.apply(proposals, [note.id])
