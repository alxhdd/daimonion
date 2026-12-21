"""The transcripts of a namespace, against a real database: the inbox, the reading, the output."""

import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from daimonion.reading import NoReader, RawEntry
from daimonion.store.database import Database
from daimonion.store.place import Origin, SessionId
from daimonion.store.setup import DATABASE_PREFIX, AdminConnection, Namespace
from daimonion.store.transcripts import (
    CallId,
    OutputNotKept,
    OutputSetting,
    Piece,
    Transcripts,
    UnknownCall,
    key_of,
    read_output_setting,
    set_output_setting,
)

pytestmark = pytest.mark.anyio

RAW = Path(__file__).with_name("raw")
LAPTOP = Origin("claude-code", "laptop")


def lines_of(name: str) -> list[str]:
    return (RAW / name).read_text().splitlines()


def entries(lines: list[str], file: str = "transcript", start: int = 0) -> list[RawEntry]:
    return [
        RawEntry(file, start + place, key_of(line), line, len(line.encode()))
        for place, line in enumerate(lines)
    ]


def whole(file: str, text: str) -> RawEntry:
    return RawEntry(file, 0, key_of(text), text, len(text.encode()))


def session() -> SessionId:
    return SessionId(uuid.uuid7())


def owner_says(text: str, at: int = 0) -> str:
    return json.dumps(
        {
            "type": "user",
            "timestamp": f"2026-12-20T11:00:{at:02d}.000Z",
            "isSidechain": False,
            "origin": {"kind": "human"},
            "message": {"role": "user", "content": text},
        }
    )


def calls(tool: str, id: str) -> str:
    block = {"type": "tool_use", "id": id, "name": tool, "input": {"made": "up"}}
    return json.dumps({"type": "assistant", "message": {"role": "assistant", "content": [block]}})


def returns(id: str, output: str) -> str:
    block = {"type": "tool_result", "tool_use_id": id, "is_error": False, "content": output}
    return json.dumps({"type": "user", "message": {"role": "user", "content": [block]}})


def all_rows(admin: AdminConnection, namespace: Namespace) -> dict[str, list[Any]]:
    """Every stored turn, piece, call and result, to show that none was changed."""
    with admin.connect(DATABASE_PREFIX + namespace) as conn:
        return {
            table: conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()  # noqa: S608
            for table in ("observations", "pieces", "calls", "results")
        }


def texts(pieces: tuple[Piece, ...] | list[Piece]) -> list[tuple[str, str | None]]:
    return [(piece.kind, piece.call.tool if piece.call else piece.text) for piece in pieces]


async def test_an_entry_delivered_twice_is_stored_once(database: Database) -> None:
    transcripts, mine = Transcripts(database), session()
    lines = lines_of("claude_code_session.jsonl")

    first = await transcripts.receive(mine, None, LAPTOP, None, entries(lines[:3]))
    assert (first.session, first.stored, first.already) == (mine, 3, 0)
    again = await transcripts.receive(mine, None, LAPTOP, None, entries(lines[:4]))
    assert (again.stored, again.already) == (1, 3)

    # And what was found in an entry is stored once, however often it is read.
    assert await transcripts.read_waiting(mine) == 4
    assert await transcripts.read_waiting(mine) == 0
    await transcripts.receive(mine, None, LAPTOP, None, entries(lines[:4]))
    assert await transcripts.read_waiting(mine) == 0
    assert len(await transcripts.turns(mine, 0, 50)) == 1


async def test_a_turn_arrives_in_pieces_and_nothing_stored_is_changed(
    admin: AdminConnection, database: Database, namespace: Namespace
) -> None:
    transcripts, mine = Transcripts(database), session()
    lines = lines_of("claude_code_session.jsonl")[2:7]
    project = uuid.uuid7()

    async def deliver(place: int) -> int:
        await transcripts.receive(mine, project, LAPTOP, None, entries([lines[place]], start=place))  # pyright: ignore[reportArgumentType]
        return await transcripts.read_waiting(mine)

    # The owner's message: the turn is stored when it arrives.
    assert await deliver(0) == 1
    (turn,) = await transcripts.turns(mine, 0, 50)
    assert turn.message == "  How many lines are in notes.txt?\n"
    assert turn.from_owner is True and turn.pieces == ()
    assert turn.opened_at == datetime(2026, 12, 20, 10, 0, 1, tzinfo=UTC)
    stored = all_rows(admin, namespace)
    tagged = stored["observations"][0]
    assert {"turn", "claude-code", "laptop", project, mine} <= set(tagged)

    # Private reasoning: read, and nothing of it kept.
    assert await deliver(1) == 1
    # A reply and a call, with no result yet.
    assert await deliver(2) == 1
    (turn,) = await transcripts.turns(mine, 0, 50)
    assert texts(turn.pieces) == [("reply", "I will count them."), ("call", "Bash")]
    call = turn.pieces[1].call
    assert call is not None and (call.failed, call.size, call.output) == (None, None, "none")
    assert json.loads(call.input) == {"command": "wc -l notes.txt"}

    # Its result: the call has its size, did not fail, and its output is kept apart.
    assert await deliver(3) == 1
    (turn,) = await transcripts.turns(mine, 0, 50)
    call = turn.pieces[1].call
    assert call is not None and (call.failed, call.size, call.output) == (False, 11, "kept")
    assert (await transcripts.output(call.id)).body == "3 notes.txt"
    assert "3 notes.txt" not in repr(turn)

    assert await deliver(4) == 1
    (turn,) = await transcripts.turns(mine, 0, 50)
    assert texts(turn.pieces)[-1] == ("reply", "Three lines.")

    # Every row stored on the way is still exactly as it was first stored.
    final = all_rows(admin, namespace)
    for table, rows in stored.items():
        assert final[table][: len(rows)] == rows
    assert "private thought" not in repr(final)


async def test_a_whole_session_is_in_order_with_what_came_before_the_first_turn(
    database: Database,
) -> None:
    transcripts, mine = Transcripts(database), session()
    lines = lines_of("claude_code_session.jsonl")
    # Delivered back to front: the order is the outside agent's own, not the arrival's.
    for place in reversed(range(0, len(lines), 4)):
        await transcripts.receive(
            mine, None, LAPTOP, None, entries(lines[place : place + 4], start=place)
        )
    await transcripts.read_waiting(mine)
    # The results in the first batch read came before their calls, and waited.
    await transcripts.read_waiting(mine)

    assert texts(await transcripts.before(mine)) == [("notice", "Made-up context from a hook.")]
    first, second = await transcripts.turns(mine, 0, 50)
    assert texts(first.pieces) == [
        ("reply", "I will count them."),
        ("call", "Bash"),
        ("reply", "Three lines."),
    ]
    assert second.message == "Now list the folder, and ask a helper to check it."
    assert texts(second.pieces) == [
        ("call", "Bash"),
        ("call", "Read"),
        ("call", "Agent"),
        ("notice", "<local-command-stdout>made-up command output</local-command-stdout>"),
        ("agent_summary", "Made-up summary: the owner counted lines and listed a folder."),
        ("notice", "API Error: made up"),
        ("reply", "All done."),
    ]
    assert await transcripts.turns(mine, 1, 50) == [second]
    assert await transcripts.turns(mine, 0, 1) == [first]
    assert await transcripts.turns(mine, 2, 50) == []

    spilled, failed, agent = (piece.call for piece in second.pieces[:3])
    assert spilled is not None and failed is not None and agent is not None
    # The large output has not arrived: its file is an entry of its own.
    assert (spilled.failed, spilled.size, spilled.output) == (False, None, "none")
    assert (failed.failed, failed.output) == (True, "kept")
    with pytest.raises(OutputNotKept) as waiting:
        await transcripts.output(spilled.id)
    assert waiting.value.state == "none"

    listing = "a.txt\n" * 12000
    await transcripts.receive(
        mine, None, LAPTOP, None, [whole("tool-results/bmadeup01.txt", listing)]
    )
    assert await transcripts.read_waiting(mine) == 1
    (second,) = await transcripts.turns(mine, 1, 50)
    spilled = second.pieces[0].call
    assert spilled is not None and (spilled.size, spilled.output) == (72000, "kept")
    assert (await transcripts.output(spilled.id)).body == listing

    figures = (await transcripts.figures([mine, session()]))[mine]
    assert (figures.turns, figures.not_understood) == (2, 0)
    assert figures.last_activity is not None
    with pytest.raises(UnknownCall):
        await transcripts.output(CallId(uuid.uuid7()))


async def test_a_child_session_is_never_the_owners_words_and_its_call_is_known(
    database: Database,
) -> None:
    transcripts, parent, child = Transcripts(database), session(), session()
    await transcripts.receive(
        parent, None, LAPTOP, None, entries(lines_of("claude_code_session.jsonl"))
    )
    meta = json.dumps({"agentType": "general-purpose", "toolUseId": "toolu_made_up_4"})
    await transcripts.receive(
        parent, None, LAPTOP, None, [whole("subagents/agent-amadeup1.meta.json", meta)]
    )
    await transcripts.receive(
        child, None, LAPTOP, parent, entries(lines_of("claude_code_child.jsonl"))
    )
    await transcripts.read_waiting(parent)
    await transcripts.read_waiting(child)

    (turn,) = await transcripts.turns(child, 0, 50)
    assert turn.from_owner is False and turn.message == "Check the folder."
    assert texts(turn.pieces) == [("reply", "The folder is fine.")]

    _, second = await transcripts.turns(parent, 0, 50)
    agent = second.pieces[2].call
    assert agent is not None and agent.child == "subagents/agent-amadeup1"
    assert await transcripts.started(parent) == {"subagents/agent-amadeup1": agent.id}


async def test_a_childs_large_output_arrives_with_its_parent(database: Database) -> None:
    transcripts, parent, child = Transcripts(database), session(), session()
    spilled = json.loads(lines_of("claude_code_session.jsonl")[10])
    spilled["message"]["content"][0]["tool_use_id"] = "toolu_child_1"
    await transcripts.receive(
        parent,
        None,
        LAPTOP,
        None,
        [*entries([owner_says("Go")]), whole("tool-results/bmadeup01.txt", "the whole output")],
    )
    await transcripts.read_waiting(parent)
    await transcripts.receive(
        child, None, LAPTOP, parent, entries([calls("Bash", "toolu_child_1"), json.dumps(spilled)])
    )
    await transcripts.read_waiting(child)

    (call,) = (piece.call for piece in await transcripts.before(child))
    assert call is not None and call.output == "kept"
    assert (await transcripts.output(call.id)).body == "the whole output"


async def test_an_entry_nobody_understands_waits_counted_and_keeps_its_raw_text(
    admin: AdminConnection, database: Database, namespace: Namespace
) -> None:
    transcripts, mine = Transcripts(database), session()
    odd = json.dumps({"type": "a-kind-of-line-from-next-year", "text": "hello"})
    lines = [*lines_of("claude_code_session.jsonl")[:10], odd]
    await transcripts.receive(mine, None, LAPTOP, None, entries(lines))

    assert await transcripts.read_waiting(mine) == 10
    assert (await transcripts.figures([mine]))[mine].not_understood == 1
    assert await transcripts.unread() == [mine]
    # A later reading tries it again, so a newer reader picks it up.
    assert await transcripts.read_waiting(mine) == 0

    def raw_held() -> list[tuple[str, bool, str | None]]:
        with admin.connect(DATABASE_PREFIX + namespace) as conn:
            return conn.execute(
                "SELECT state, raw IS NOT NULL, reason FROM raw_entries ORDER BY position"
            ).fetchall()

    assert raw_held() == [("read", True, None)] * 10 + [
        ("not_understood", True, "the reader for claude-code does not know its shape")
    ]
    now = datetime.now(UTC)
    assert await transcripts.sweep(now + timedelta(days=29)) == 0
    assert await transcripts.sweep(now + timedelta(days=40)) == 10
    assert raw_held()[:10] == [("read", False, None)] * 10
    assert raw_held()[10][:2] == ("not_understood", True)

    # Emptied, and still known: sent again, the ten are ignored.
    again = await transcripts.receive(mine, None, LAPTOP, None, entries(lines))
    assert (again.stored, again.already) == (0, 11)
    assert len(await transcripts.turns(mine, 0, 50)) == 2


async def test_text_the_database_cannot_hold_is_kept_as_an_entry_nobody_could_read(
    database: Database,
) -> None:
    transcripts, mine = Transcripts(database), session()
    nul = "a\x00b"
    broken = RawEntry("transcript", 0, "0" * 64, nul, 3)
    # A NUL that JSON carries in escaped form reaches the reader, and is in what it finds.
    hidden = returns("toolu_1", "before\x00after")
    assert "\x00" not in hidden
    await transcripts.receive(
        mine,
        None,
        LAPTOP,
        None,
        [broken, *entries([owner_says("Go"), calls("Bash", "toolu_1"), hidden], start=1)],
    )
    assert await transcripts.read_waiting(mine) == 2
    assert (await transcripts.figures([mine]))[mine].not_understood == 2


async def test_under_keep_none_the_call_is_recorded_and_its_output_is_not(
    admin: AdminConnection, database: Database, namespace: Namespace
) -> None:
    transcripts, mine = Transcripts(database), session()
    assert await transcripts.setting() == OutputSetting("all", 65536)
    assert set_output_setting(admin, namespace, "none") == OutputSetting("none", 65536)
    assert await transcripts.setting() == read_output_setting(admin, namespace)

    await transcripts.receive(
        mine, None, LAPTOP, None, entries(lines_of("claude_code_session.jsonl")[2:7])
    )
    await transcripts.read_waiting(mine)
    (turn,) = await transcripts.turns(mine, 0, 50)
    call = turn.pieces[1].call
    assert call is not None and (call.tool, call.failed, call.size) == ("Bash", False, 11)
    assert call.output == "never_kept"
    with pytest.raises(OutputNotKept) as refused:
        await transcripts.output(call.id)
    assert refused.value.state == "never_kept"

    # One command back, and what arrives from then on is kept again.
    set_output_setting(admin, namespace, "all")
    more = [calls("Bash", "toolu_2"), returns("toolu_2", "kept again")]
    await transcripts.receive(mine, None, LAPTOP, None, entries(more, start=5))
    await transcripts.read_waiting(mine)
    (turn,) = await transcripts.turns(mine, 0, 50)
    later = turn.pieces[-1].call
    assert later is not None and later.output == "kept"


async def test_under_keep_what_matters_a_large_old_output_goes_and_its_call_stays(
    admin: AdminConnection, database: Database, namespace: Namespace
) -> None:
    transcripts, mine = Transcripts(database), session()
    small, large = "x" * 1024, "y" * 1024 * 1024
    lines = [
        owner_says("Go"),
        calls("Bash", "toolu_small"),
        calls("Bash", "toolu_large"),
        returns("toolu_small", small),
        returns("toolu_large", large),
    ]
    await transcripts.receive(mine, None, LAPTOP, None, entries(lines))
    await transcripts.read_waiting(mine)
    soon, later = datetime.now(UTC) + timedelta(days=29), datetime.now(UTC) + timedelta(days=31)

    # Under keep all nothing is ever removed, whatever its age.
    assert await transcripts.sweep(later) == 5
    assert set_output_setting(admin, namespace, "what_matters", 65536).keep == "what_matters"
    assert await transcripts.sweep(soon) == 0
    assert await transcripts.sweep(later) == 1

    (turn,) = await transcripts.turns(mine, 0, 50)
    kept, gone = (piece.call for piece in turn.pieces)
    assert kept is not None and gone is not None
    assert (kept.output, kept.size) == ("kept", 1024)
    assert (gone.tool, gone.failed, gone.size, gone.output) == ("Bash", False, 1048576, "discarded")
    assert (await transcripts.output(kept.id)).body == small
    with pytest.raises(OutputNotKept) as refused:
        await transcripts.output(gone.id)
    assert refused.value.state == "discarded"

    # The limit is a setting of its own; the keeping stays as it was.
    assert set_output_setting(admin, namespace, limit=512) == OutputSetting("what_matters", 512)
    assert await transcripts.sweep(later) == 1


async def test_a_session_of_an_agent_without_a_reader_waits_in_the_inbox(
    database: Database,
) -> None:
    transcripts, mine = Transcripts(database), session()
    await transcripts.receive(
        mine, None, Origin("some-other-agent", "laptop"), None, entries(["x"])
    )
    with pytest.raises(NoReader):
        await transcripts.read_waiting(mine)
    assert await transcripts.unread() == [mine]


async def test_readings_of_one_session_asked_for_together_read_each_entry_once(
    database: Database,
) -> None:
    import anyio

    transcripts, mine = Transcripts(database), session()
    await transcripts.receive(
        mine, None, LAPTOP, None, entries(lines_of("claude_code_session.jsonl"))
    )
    understood: list[int] = []

    async def read() -> None:
        understood.append(await transcripts.read_waiting(mine))

    async with anyio.create_task_group() as together:
        for _ in range(4):
            together.start_soon(read)
    assert sum(understood) == 17
    assert len(await transcripts.turns(mine, 0, 50)) == 2
