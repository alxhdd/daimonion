"""The kernel itself: what it can do, whichever way it is reached.

The tools are one face onto this; the dashboard, the hooks and the command line
will be others. A face works out who is calling, then calls in here.
"""

import logging
from collections.abc import Mapping
from dataclasses import dataclass

from daimonion.consolidation import Distiller, NoteConsolidator, Verdict
from daimonion.store.database import Database, StoreUnavailable
from daimonion.store.memory import Memory, MemoryKind, MemoryStore, Observation, Origin
from daimonion.store.setup import Namespace

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Caller:
    """Who is calling and where their words belong. Never taken from a model."""

    namespace: Namespace
    origin: Origin


class NothingToRemember(ValueError):
    """The text is empty once surrounding whitespace is removed."""


@dataclass(frozen=True)
class Remembered:
    note: Observation
    # None when the note is stored but could not be consolidated.
    verdicts: list[Verdict] | None


class Kernel:
    def __init__(self, databases: Mapping[Namespace, Database], distiller: Distiller) -> None:
        self._stores = {name: MemoryStore(database) for name, database in databases.items()}
        self._consolidators = {
            name: NoteConsolidator(store, distiller) for name, store in self._stores.items()
        }

    async def remember(self, caller: Caller, text: str, kind: MemoryKind) -> Remembered:
        """Store an explicit note, then make it a memory at once.

        These are two steps on purpose. Once the note is stored, nothing that
        goes wrong afterwards can lose the owner's words.
        """
        if not text.strip():
            raise NothingToRemember("there is nothing to remember: the text is empty")
        note = await self._stores[caller.namespace].record_note(text, caller.origin)
        try:
            verdicts = await self._consolidators[caller.namespace].consolidate(note, kind)
        except StoreUnavailable:
            logger.exception("note %s is stored but not consolidated", note.id)
            return Remembered(note, None)
        return Remembered(note, verdicts)

    async def recall(self, caller: Caller, question: str) -> list[Memory]:
        return await self._stores[caller.namespace].search(question)
