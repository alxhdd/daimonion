"""The prepared handover and what a session is given from it, against a real namespace."""

import uuid
from datetime import UTC, datetime

import anyio
import pytest

from daimonion.character import SHEET_CHARACTERS, SheetTooLong, read_character, set_character
from daimonion.handover import Handovers, write_body
from daimonion.store.database import Database
from daimonion.store.memory import Memory, MemoryId, MemoryKind, MemoryStore
from daimonion.store.place import Origin, ProjectId, SessionId
from daimonion.store.setup import AdminConnection

pytestmark = pytest.mark.anyio

ORIGIN = Origin("claude-code", "laptop")


def project() -> ProjectId:
    return ProjectId(uuid.uuid7())


def session() -> SessionId:
    return SessionId(uuid.uuid7())


async def hold(
    store: MemoryStore, body: str, kind: MemoryKind = "fact", where: ProjectId | None = None
) -> MemoryId:
    note = await store.record_note(body, ORIGIN, where)
    return (await store.add_memory(kind, body, [note.id], where)).id


def memory(kind: MemoryKind, body: str) -> Memory:
    return Memory(MemoryId(uuid.uuid7()), datetime(2026, 12, 18, tzinfo=UTC), kind, body, None, ())


def test_the_body_is_filled_in_order_and_stops_at_the_limit() -> None:
    memories = [
        memory("preference", "one two three"),
        memory("decision", "four five six"),
        memory("fact", "long " * 30),
        memory("fact", "twelve"),
    ]
    body, kept = write_body(memories, limit=40)
    assert [m.body for m in kept] == ["one two three", "four five six"]
    assert body.splitlines() == [
        "Preferences:",
        "- one two three (2026-12-18)",
        "",
        "Decisions, newest first:",
        "- four five six (2026-12-18)",
        "",
        "2 more memories were left out to keep this short; recall reaches them.",
    ]


def test_the_body_says_so_when_the_preferences_alone_do_not_fit() -> None:
    body, kept = write_body([memory("preference", "a b c"), memory("preference", "d " * 30)], 30)
    assert len(kept) == 1
    assert body.endswith(
        "The preferences alone do not fit here. "
        "1 more memory was left out to keep this short; recall reaches them."
    )


@pytest.mark.parametrize("kind", ["preference", "fact"])
def test_the_whole_body_stays_within_the_limit(kind: MemoryKind) -> None:
    # Headings, dates and the closing line count too, not only the memories' own words.
    body, kept = write_body([memory(kind, "ten words " * 5) for _ in range(300)], 2000)
    assert 1900 < len(body.split()) <= 2000
    assert 0 < len(kept) < 300


def test_nothing_to_hand_over_is_an_empty_body() -> None:
    assert write_body([]) == ("", [])


async def test_a_handover_holds_the_general_memories_and_the_projects_own(
    database: Database,
) -> None:
    store = MemoryStore(database)
    here, there = project(), project()
    await hold(store, "The API listens on 8787", "fact", here)
    await hold(store, "Use Redis for the counters", "proposal", here)
    await hold(store, "Tabs, not spaces", "preference")
    await hold(store, "The shop runs on Rails", "fact", there)

    handovers = Handovers(database, store)
    assert (await handovers.prepared(here)).body.splitlines()[::3] == [
        "Preferences:",
        "Open proposals:",
        "Facts, newest first:",
    ]
    mine = (await handovers.prepared(here)).body
    assert "8787" in mine and "Tabs" in mine and "Rails" not in mine
    theirs = (await handovers.prepared(there)).body
    assert "Rails" in theirs and "Tabs" in theirs and "8787" not in theirs
    # A session outside any repository gets the general memories only.
    outside = (await handovers.prepared(None)).body
    assert "Tabs" in outside and "8787" not in outside and "Rails" not in outside


async def test_a_change_to_memory_makes_the_handovers_it_touches_stale(
    database: Database, admin: AdminConnection
) -> None:
    store = MemoryStore(database)
    handovers = Handovers(database, store)
    here, there = project(), project()
    for scope in (here, there, None):
        await handovers.prepared(scope)

    def stale() -> set[ProjectId | None]:
        with admin.connect(database_name(database)) as conn:
            return {row[0] for row in conn.execute("SELECT project FROM handovers WHERE stale")}

    await hold(store, "Only here", "fact", here)
    assert stale() == {here}
    assert "Only here" in (await handovers.prepared(here)).body
    assert stale() == set()

    await hold(store, "Everywhere", "preference")
    assert stale() == {here, there, None}
    assert await handovers.refresh() == 3
    assert stale() == set()
    assert await handovers.refresh() == 0


async def test_a_resumed_session_is_given_only_what_is_new(database: Database) -> None:
    store = MemoryStore(database)
    handovers = Handovers(database, store)
    here, mine, yours = project(), session(), session()
    await hold(store, "The API listens on 8787", "fact", here)

    assert "8787" in await handovers.deliver(mine, here, "startup")
    assert await handovers.deliver(mine, here, "resume") == ""

    await hold(store, "Deploys are on Thursdays", "decision", here)
    new = await handovers.deliver(mine, here, "resume")
    assert "Thursdays" in new and "8787" not in new
    assert await handovers.deliver(mine, here, "resume") == ""

    # After compaction the host's model has nothing, so it is given everything.
    again = await handovers.deliver(mine, here, "compact")
    assert "Thursdays" in again and "8787" in again
    # What one session was given says nothing about another.
    assert "8787" in await handovers.deliver(yours, here, "resume")


async def test_a_memory_added_while_a_handover_is_built_is_never_lost(database: Database) -> None:
    store = MemoryStore(database)
    handovers = Handovers(database, store)
    here = project()

    async def add(number: int) -> None:
        await hold(store, f"Fact number {number}", "fact", here)

    async def build() -> None:
        await handovers.prepared(here)

    async with anyio.create_task_group() as together:
        for number in range(12):
            together.start_soon(add, number)
            together.start_soon(build)
    # Whatever order they ran in, the handover asked for now holds all twelve.
    assert len((await handovers.prepared(here)).memories) == 12


@pytest.mark.usefixtures("settings")
def test_a_part_of_the_sheet_left_out_stays_as_it_was(admin: AdminConnection) -> None:
    set_character(admin, name="Kisuke", voice="Dry.", instructions="Be brief.")
    assert set_character(admin, instructions="Ask before deleting.").name == "Kisuke"
    sheet = read_character(admin)
    assert sheet is not None
    assert (sheet.voice, sheet.instructions) == ("Dry.", "Ask before deleting.")


@pytest.mark.usefixtures("settings")
def test_a_sheet_that_is_too_long_is_refused(admin: AdminConnection) -> None:
    before = set_character(admin, instructions="Be brief.")
    with pytest.raises(SheetTooLong):
        set_character(admin, instructions="x" * (SHEET_CHARACTERS + 1))
    assert read_character(admin) == before


def database_name(database: Database) -> str:
    return "daimonion_" + database._name  # pyright: ignore[reportPrivateUsage]
