"""The memory store and the gate in front of it, against a real namespace."""

import uuid

import pytest

from daimonion.consolidation import Added, NewMemory, ProposalGate, Refused
from daimonion.store.database import Database
from daimonion.store.memory import MemoryStore, ObservationId, UnknownObservation
from daimonion.store.place import Origin
from daimonion.store.setup import AdminConnection

pytestmark = pytest.mark.anyio

ORIGIN = Origin("claude-code", "laptop")


async def hold(store: MemoryStore, body: str) -> None:
    note = await store.record_note(body, ORIGIN)
    await store.add_memory("fact", body, [note.id])


async def test_a_note_is_kept_as_it_arrived(database: Database) -> None:
    note = await MemoryStore(database).record_note("  two\n spaces ", ORIGIN)
    assert note.body == "  two\n spaces "


async def test_the_same_note_sent_twice_is_stored_once(database: Database) -> None:
    store = MemoryStore(database)
    sent = ObservationId(uuid.uuid7())
    first = await store.record_note("once", ORIGIN, id=sent)
    assert await store.record_note("something else", ORIGIN, id=sent) == first


async def test_a_memory_without_its_source_is_not_stored(database: Database) -> None:
    store = MemoryStore(database)
    with pytest.raises(UnknownObservation):
        await store.add_memory("fact", "an orphan", [ObservationId(uuid.uuid7())])
    assert await store.search("orphan") == []


async def test_search_puts_the_closest_first(database: Database) -> None:
    store = MemoryStore(database)
    await hold(store, "The deploy script lives in the tools folder")
    await hold(store, "We deploy on Thursdays, never on a release day")
    await hold(store, "Lunch is at noon")

    found = [memory.body for memory in await store.search("which day do we deploy?")]
    assert found == [
        "We deploy on Thursdays, never on a release day",
        "The deploy script lives in the tools folder",
    ]


@pytest.mark.parametrize("question", ["the colour of the carpet", "what is the", "", "&|!'():*"])
async def test_nothing_close_is_an_empty_answer(database: Database, question: str) -> None:
    store = MemoryStore(database)
    await hold(store, "We deploy on Thursdays")
    assert await store.search(question) == []


async def test_search_returns_at_most_eight(database: Database) -> None:
    store = MemoryStore(database)
    for number in range(10):
        await hold(store, f"Server number {number}")
    assert len(await store.search("server")) == 8


async def test_the_gate_refuses_one_proposal_and_applies_the_next(database: Database) -> None:
    store = MemoryStore(database)
    shown = await store.record_note("shown", ORIGIN)
    hidden = await store.record_note("hidden", ORIGIN)

    verdicts = await ProposalGate(store).apply(
        [
            NewMemory("fact", "cites what it was not shown", (hidden.id,)),
            NewMemory("fact", "cites nothing", ()),
            NewMemory("fact", "   ", (shown.id,)),
            NewMemory("fact", "cites what it was shown", (shown.id,)),
        ],
        [shown],
    )
    assert [type(verdict) for verdict in verdicts] == [Refused, Refused, Refused, Added]
    assert len(await store.search("cites")) == 1


async def test_a_lost_connection_is_replaced(database: Database, admin: AdminConnection) -> None:
    store = MemoryStore(database)
    await hold(store, "We deploy on Thursdays")
    with admin.connect() as conn:
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE usename LIKE 'daimonion_t\\_%'"
        )
    assert len(await store.search("deploy")) == 1
