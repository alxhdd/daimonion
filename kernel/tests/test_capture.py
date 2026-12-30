"""A session's store sent to the agent side and read back on the owner side: a real kernel.

Both sides are served, each on a port of its own, because only a real server
can show that the two are closed to each other.
"""

import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import anyio
import httpx2
import pytest

from conftest import OWNER_KEY
from daimonion import console
from daimonion.hooks import DELIVERY_BYTES
from daimonion.settings import Settings
from daimonion.store.setup import AdminConnection, Namespace
from daimonion.store.transcripts import key_of, set_output_setting
from over_http import running_both

pytestmark = pytest.mark.anyio

RAW = Path(__file__).with_name("raw")
SHOP = {"root": "/code/shop", "remote": "git@github.com:me/shop.git"}


def raw_entries(lines: list[str], file: str = "transcript", start: int = 0) -> list[dict[str, Any]]:
    return [
        {
            "file": file,
            "position": start + place,
            "key": key_of(line),
            "raw": line,
            "size": len(line.encode()),
        }
        for place, line in enumerate(lines)
    ]


def delivery(host_session: str, entries: list[dict[str, Any]], **place: Any) -> dict[str, Any]:
    return {
        "host": "claude-code",
        "adapter": "0.0.1",
        "host_session": host_session,
        "parent_host_session": None,
        "folder": place.get("root") or "/tmp",
        "root": None,
        "main_root": None,
        "remote": None,
        "entries": entries,
        **place,
    }


class Sides:
    """The two sides of one running kernel, each with the credential that opens it."""

    def __init__(self, agent: str, owner: str, token: str, namespace: str) -> None:
        self.agent, self.owner, self.namespace = agent, owner, namespace
        self.token = {"Authorization": f"Bearer {token}"}
        self.key = {"Authorization": f"Bearer {OWNER_KEY}"}

    async def send(self, body: dict[str, Any]) -> dict[str, Any]:
        async with httpx2.AsyncClient(headers=self.token) as http:
            answer = await http.post(f"{self.agent}/hooks/transcript", json=body)
        assert answer.status_code == 200, answer.text
        return answer.json()

    async def ask(self, path: str, status: int = 200) -> Any:
        async with httpx2.AsyncClient(headers=self.key) as http:
            answer = await http.get(f"{self.owner}/owner/{self.namespace}/{path}")
        assert answer.status_code == status, answer.text
        return answer.json()

    async def transcript(self, session: str, turns: int) -> dict[str, Any]:
        """The session's transcript, once the reading nobody waits for has caught up."""
        with anyio.fail_after(10):
            while True:
                held = await self.ask(f"sessions/{session}/transcript")
                if len(held["turns"]) >= turns:
                    return held
                await anyio.sleep(0.02)

    async def settled(self) -> None:
        """Wait until the queue holds nothing due or running: all that was sent is read.

        What is queued for later, such as tomorrow's sweep, is not waited for.
        """
        with anyio.fail_after(10):
            while True:
                held = await self.ask("queue")
                now = datetime.now(UTC)
                due = [i for i in held["queued"] if datetime.fromisoformat(i["run_at"]) <= now]
                if not due and not held["running"]:
                    assert held["failed"] == []
                    return
                await anyio.sleep(0.02)


def session_lines() -> list[str]:
    return (RAW / "claude_code_session.jsonl").read_text().splitlines()


async def test_down_the_cascade_from_a_namespace_to_one_tool_output(
    settings: Settings, namespace: Namespace, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    machine, token = fresh_token()
    lines = session_lines()
    async with running_both(settings) as (agent, owner):
        sides = Sides(agent, owner, token, namespace)
        # A session the kernel has never heard of is added when its first entries arrive.
        first = await sides.send(delivery("abc", raw_entries(lines[:7]), **SHOP))
        assert (first["stored"], first["already"]) == (7, 0)
        again = await sides.send(delivery("abc", raw_entries(lines), **SHOP))
        assert again == {"session": first["session"], "stored": 10, "already": 7}
        meta = json.dumps({"agentType": "general-purpose", "toolUseId": "toolu_made_up_4"})
        beside = [
            *raw_entries(["a.txt\n" * 12000], "tool-results/bmadeup01.txt"),
            *raw_entries([meta], "subagents/agent-amadeup1.meta.json"),
        ]
        await sides.send(delivery("abc", beside, **SHOP))
        child_lines = (RAW / "claude_code_child.jsonl").read_text().splitlines()
        child = await sides.send(
            delivery(
                "abc/subagents/agent-amadeup1",
                raw_entries(child_lines),
                parent_host_session="abc",
                **SHOP,
            )
        )
        outside = await sides.send(delivery("elsewhere", raw_entries(lines[:3])))
        # The readings run on the queue, several at once and in no promised order.
        await sides.settled()

        # The namespace's projects, and beside them the sessions outside any repository.
        listed = await sides.ask("projects")
        (project,) = listed["projects"]
        assert project["remotes"] == ["github.com/me/shop"]
        assert project["roots"] == [f"{machine}: /code/shop"]
        # The child session is not counted, and its activity is its project's.
        assert project["sessions"] == 1 and project["last_activity"] is not None
        assert listed["outside"] == 1 and listed["outside_last_activity"] is not None

        # The project's sessions: the child is reached from its parent, not listed.
        (line,) = await sides.ask(f"projects/{project['id']}/sessions")
        assert line["id"] == first["session"] and line["project"] == project["id"]
        assert line["origin"] == {"host": "claude-code", "machine": machine}
        assert (line["turns"], line["children"], line["not_understood"]) == (2, 1, 0)
        assert (line["parent"], line["started_by"]) == (None, None)
        (elsewhere,) = await sides.ask("projects/none/sessions")
        assert elsewhere["id"] == outside["session"] and elsewhere["turns"] == 1

        # The transcript: every call's line, and no output however small.
        held = await sides.transcript(first["session"], 2)
        assert held["session"] == line and held["more_from"] is None
        assert [piece["text"] for piece in held["before"]] == ["Made-up context from a hook."]
        counted, listing = held["turns"]
        assert counted["message"] == "  How many lines are in notes.txt?\n"
        assert counted["from_owner"] is True and counted["opened_at"].startswith("2026-12-20T10:00")
        small = counted["pieces"][1]["call"]
        assert (small["tool"], small["failed"], small["size"], small["output"]) == (
            "Bash",
            False,
            11,
            "kept",
        )
        assert "3 notes.txt" not in json.dumps(held) and "private thought" not in json.dumps(held)
        large, failed, helper = (piece["call"] for piece in listing["pieces"][:3])
        assert (large["size"], large["output"]) == (72000, "kept")
        assert (failed["failed"], failed["output"]) == (True, "kept")
        assert helper["child"] == child["session"]

        # One output, from its own address.
        output = await sides.ask(f"outputs/{small['id']}")
        assert output == {"call": small["id"], "size": 11, "body": "3 notes.txt"}
        assert (await sides.ask(f"outputs/{large['id']}"))["body"] == "a.txt\n" * 12000

        # The child session names its parent and the call that started it.
        below = await sides.transcript(child["session"], 1)
        assert below["session"]["parent"] == first["session"]
        assert below["session"]["started_by"] == helper["id"]
        assert [turn["from_owner"] for turn in below["turns"]] == [False]

        # The console sees the same, through the same addresses.
        def at_the_console() -> list[list[str]]:
            return [
                console.show_projects(namespace),
                console.show_sessions(namespace, project["id"], 0),
                console.show_sessions(namespace, "none", 0),
                console.show_transcript(namespace, first["session"], 0),
                console.show_output(namespace, small["id"]),
            ]

        with pytest.MonkeyPatch.context() as patched:
            patched.setenv("DAIMONION_OWNER_URL", owner)
            patched.setenv("DAIMONION_OWNER_KEY", OWNER_KEY)
            projects, sessions, none, transcript, shown = await anyio.to_thread.run_sync(
                at_the_console
            )
            assert projects[0].startswith(f"{project['id']}  github.com/me/shop  1 session, ")
            assert projects[1].startswith("none  (outside any repository)  1 session, ")
            assert sessions[0].startswith(f"{first['session']}  claude-code on {machine}  2 turns")
            assert "1 child session" in sessions[0] and len(none) == 1
            assert "Owner, 2026-12-20T10:00:01+00:00:" in transcript
            assert f"Started the child session {child['session']}." in transcript
            assert f"Call Bash (done, 11 bytes; output: daimonion output {small['id']}):" in (
                transcript
            )
            assert shown == ["3 notes.txt"]

            patched.setenv("DAIMONION_OWNER_KEY", "x" * 40)
            with pytest.raises(console.OwnerSideRefused, match="the owner key is required"):
                await anyio.to_thread.run_sync(console.show_projects, namespace)
            patched.delenv("DAIMONION_OWNER_KEY")
            with pytest.raises(console.OwnerSideRefused, match="DAIMONION_OWNER_KEY is not set"):
                await anyio.to_thread.run_sync(console.show_projects, namespace)


async def test_the_two_sides_are_closed_to_each_other(
    settings: Settings, namespace: Namespace, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_both(settings) as (agent, owner), httpx2.AsyncClient() as http:
        sides = Sides(agent, owner, token, namespace)
        sent = await sides.send(delivery("abc", raw_entries(session_lines()[:3]), **SHOP))
        reading = [
            f"/owner/{namespace}/projects",
            f"/owner/{namespace}/projects/none/sessions",
            f"/owner/{namespace}/sessions/{sent['session']}/transcript",
            f"/owner/{namespace}/outputs/{uuid.uuid7()}",
        ]
        # A machine token opens nothing on the owner side, and neither does no key.
        for path in reading:
            for headers in ({}, sides.token, {"Authorization": f"Basic {OWNER_KEY}"}):
                refused = await http.get(owner + path, headers=headers)
                assert refused.status_code == 401
                assert refused.json() == {"error": "the owner key is required"}
        # The owner key opens nothing on the agent side.
        good = delivery("abc", raw_entries(session_lines()[:3]), **SHOP)
        for path in ("/hooks/transcript", "/hooks/session-start", "/mcp"):
            assert (await http.post(agent + path, json=good, headers=sides.key)).status_code == 401
        # Nothing of one side is served on the other's port, whatever the credential.
        for headers in (sides.token, sides.key):
            assert (await http.get(agent + reading[0], headers=headers)).status_code in (401, 404)
            for path in ("/hooks/transcript", "/mcp", "/health"):
                answer = await http.post(owner + path, json=good, headers=headers)
                assert answer.status_code in (401, 404, 405)
        assert (await http.get(agent + reading[0], headers=sides.token)).status_code == 404
        assert (
            await http.post(owner + "/hooks/transcript", json=good, headers=sides.key)
        ).status_code == 404
        # And no address on the owner side takes anything but a reading.
        for path in reading:
            assert (await http.post(owner + path, json={}, headers=sides.key)).status_code == 405


async def test_the_owner_side_stays_closed_without_a_key(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    from dataclasses import replace

    from daimonion.service import running_app

    async with running_app(replace(settings, owner_key=None)) as running:
        assert running.owner is None
    assert "the owner side is not opened: DAIMONION_OWNER_KEY is not set" in caplog.text
    assert OWNER_KEY not in caplog.text


def test_a_key_that_is_too_short_is_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from daimonion.settings import read_owner_key

    monkeypatch.setenv("DAIMONION_OWNER_KEY", "x" * 31)
    assert read_owner_key() is None
    monkeypatch.setenv("DAIMONION_OWNER_KEY", "x" * 32)
    assert read_owner_key() == "x" * 32
    monkeypatch.delenv("DAIMONION_OWNER_KEY")
    assert read_owner_key() is None


async def test_what_is_asked_for_and_not_held_is_said_plainly(
    admin: AdminConnection,
    settings: Settings,
    namespace: Namespace,
    fresh_token: Callable[[], tuple[str, str]],
    fresh_namespace: Callable[[], str],
) -> None:
    _, token = fresh_token()
    set_output_setting(admin, namespace, "none")
    async with running_both(settings) as (agent, owner):
        sides = Sides(agent, owner, token, namespace)
        sent = await sides.send(delivery("abc", raw_entries(session_lines()[:7]), **SHOP))
        held = await sides.transcript(sent["session"], 1)
        with anyio.fail_after(10):
            while len(held["turns"][0]["pieces"]) < 3:
                await anyio.sleep(0.02)
                held = await sides.transcript(sent["session"], 1)
        call = held["turns"][0]["pieces"][1]["call"]
        assert call["output"] == "never_kept"
        gone = await sides.ask(f"outputs/{call['id']}", 404)
        assert gone["state"] == "never_kept" and "keep no tool output" in gone["error"]

        # A session that is held and has no turns yet is an empty list, not an error.
        only_state = await sides.send(delivery("quiet", raw_entries(session_lines()[:1])))
        assert (await sides.ask(f"sessions/{only_state['session']}/transcript"))["turns"] == []

        for path in (
            f"outputs/{uuid.uuid7()}",
            "outputs/not-an-id",
            f"sessions/{uuid.uuid7()}/transcript",
            f"projects/{uuid.uuid7()}/sessions",
            "projects/not-an-id/sessions",
        ):
            assert set(await sides.ask(path, 404)) == {"error"}
        assert set(await sides.ask("projects/none/sessions?from=x", 400)) == {"error"}
        assert await sides.ask("projects/none/sessions?from=5") == []

        # A namespace the instance does not have, and one that is another's.
        async with httpx2.AsyncClient(headers=sides.key) as http:
            for other in ("nowhere", fresh_namespace(), "Not A Name"):
                answer = await http.get(f"{owner}/owner/{other}/projects")
                assert answer.status_code == 404 and set(answer.json()) == {"error"}
            # A session of this namespace asked for under another name is not found.
            answer = await http.get(f"{owner}/owner/nowhere/sessions/{sent['session']}/transcript")
            assert answer.status_code == 404


async def test_the_receiving_address_refuses_what_it_cannot_take(
    settings: Settings, namespace: Namespace, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    line = session_lines()[2]
    good = delivery("abc", raw_entries([line]), **SHOP)
    (entry,) = raw_entries([line])
    async with running_both(settings) as (agent, owner), httpx2.AsyncClient() as http:
        sides = Sides(agent, owner, token, namespace)
        url = f"{agent}/hooks/transcript"
        assert (await http.post(url, json=good)).status_code == 401
        unreadable: list[Any] = [
            [],
            good | {"entries": []},
            good | {"entries": "lines"},
            good | {"host": ""},
            good | {"folder": "code/shop"},
            good | {"parent_host_session": 7},
            good | {"entries": [entry | {"key": "0" * 64}]},
            good | {"entries": [entry | {"key": "short"}]},
            good | {"entries": [entry | {"position": -1}]},
            good | {"entries": [entry | {"position": True}]},
            good | {"entries": [entry | {"size": "big"}]},
            good | {"entries": [entry | {"file": ""}]},
            good | {"entries": [entry | {"raw": 7}]},
            good | {"entries": ["a line"]},
        ]
        for bad in unreadable:
            answer = await http.post(url, json=bad, headers=sides.token)
            assert answer.status_code == 400, bad
        assert (await http.post(url, content=b"{", headers=sides.token)).status_code == 400

        # Too large: refused whole, and nothing of it is stored.
        huge = "x" * DELIVERY_BYTES
        too_large = await http.post(
            url, json=delivery("abc", raw_entries([huge]), **SHOP), headers=sides.token
        )
        assert too_large.status_code == 413

        # An entry too large to send arrives as its size alone.
        only_size = entry | {"raw": None, "size": 9_000_000, "file": "tool-results/big.txt"}
        took = await sides.send(good | {"entries": [entry, only_size]})
        assert (took["stored"], took["already"]) == (2, 0)
        held = await sides.transcript(took["session"], 1)
        assert held["session"]["not_understood"] == 0


ADAPTER = Path(__file__).parents[2] / "adapter" / "src"


@pytest.mark.skipif(
    not ADAPTER.is_dir(), reason="the adapter's repository is not beside the kernel"
)
async def test_the_adapters_own_sending_hook_fills_the_transcript(
    settings: Settings,
    namespace: Namespace,
    fresh_token: Callable[[], tuple[str, str]],
    tmp_path: Path,
) -> None:
    """The machine half and the kernel half together: files on disk in, a transcript out."""
    import os
    import sys
    import time

    machine, token = fresh_token()
    # A made-up session, laid out as Claude Code lays one out.
    store = tmp_path / "claude" / "projects" / "-made-up"
    beside = store / "abc"
    (beside / "tool-results").mkdir(parents=True)
    (beside / "subagents").mkdir()
    (store / "abc.jsonl").write_text((RAW / "claude_code_session.jsonl").read_text())
    (beside / "tool-results" / "bmadeup01.txt").write_text("a.txt\n" * 12000)
    (beside / "subagents" / "agent-amadeup1.meta.json").write_text(
        json.dumps({"agentType": "general-purpose", "toolUseId": "toolu_made_up_4"})
    )
    (beside / "subagents" / "agent-amadeup1.jsonl").write_text(
        (RAW / "claude_code_child.jsonl").read_text()
    )
    a_minute_ago = time.time() - 60
    for path in beside.rglob("*"):
        os.utime(path, (a_minute_ago, a_minute_ago))
    given = {"session_id": "abc", "transcript_path": str(store / "abc.jsonl"), "cwd": str(tmp_path)}

    async with running_both(settings) as (agent, owner):
        sides = Sides(agent, owner, token, namespace)
        done = await anyio.run_process(
            [sys.executable, "-I", "-c", _RUN_ADAPTER, str(ADAPTER), "hook", "send", "--work"],
            input=json.dumps(given).encode(),
            env={
                "PATH": os.environ["PATH"],
                "HOME": str(tmp_path),
                "DAIMONION_HOME": str(tmp_path / "kit"),
                "CLAUDE_CONFIG_DIR": str(tmp_path / "claude"),
                "DAIMONION_URL": agent,
                "DAIMONION_TOKEN": token,
            },
            check=False,
        )
        assert (done.returncode, done.stdout) == (0, b"")

        with anyio.fail_after(10):
            while not (listed := await sides.ask("projects/none/sessions")):
                await anyio.sleep(0.02)
        (line,) = listed
        assert line["origin"] == {"host": "claude-code", "machine": machine}
        held = await sides.transcript(line["id"], 2)
        counted, listing = held["turns"]
        assert counted["message"] == "  How many lines are in notes.txt?\n"
        large, _, helper = (piece["call"] for piece in listing["pieces"][:3])

        # The output that Claude Code kept in a file of its own, and the subagent's session.
        with anyio.fail_after(10):
            while True:
                held = await sides.transcript(line["id"], 2)
                large, _, helper = (piece["call"] for piece in held["turns"][1]["pieces"][:3])
                if large["output"] == "kept" and helper["child"]:
                    break
                await anyio.sleep(0.02)
        assert (await sides.ask(f"outputs/{large['id']}"))["body"] == "a.txt\n" * 12000
        below = await sides.transcript(helper["child"], 1)
        assert below["session"]["parent"] == line["id"]
        assert [turn["from_owner"] for turn in below["turns"]] == [False]
        (line,) = await sides.ask("projects/none/sessions")
        assert (line["turns"], line["children"], line["not_understood"]) == (2, 1, 0)


# The adapter needs nothing but the standard library, so the kernel's own
# Python can run it from its source folder.
_RUN_ADAPTER = """
import sys
sys.path.insert(0, sys.argv[1])
from daimonion_adapter.cli import main
sys.exit(main(sys.argv[2:]))
"""


async def test_the_console_lists_the_queue_and_an_items_tree(
    settings: Settings, namespace: Namespace, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_both(settings) as (agent, owner):
        sides = Sides(agent, owner, token, namespace)
        await sides.send(delivery("abc", raw_entries(session_lines()[:3])))
        await sides.settled()
        # The reading is done and no longer listed. Tomorrow's sweep is waiting.
        (sweep,) = (await sides.ask("queue"))["queued"]
        assert (sweep["kind"], sweep["key"], sweep["stuck"]) == ("sweep", "daily", False)

        with pytest.MonkeyPatch.context() as patched:
            patched.setenv("DAIMONION_OWNER_URL", owner)
            patched.setenv("DAIMONION_OWNER_KEY", OWNER_KEY)
            listed = await anyio.to_thread.run_sync(console.show_queue, namespace)
            tree = await anyio.to_thread.run_sync(console.show_queue_tree, namespace, sweep["id"])
            with pytest.raises(console.OwnerSideRefused, match="there is no item"):
                await anyio.to_thread.run_sync(console.show_queue_tree, namespace, "nonsense")
        assert listed == [
            "Stuck: none",
            "Running: none",
            "Queued: 1",
            f"  {sweep['id']}  sweep [daily]  due {sweep['run_at']}",
            "Failed: none",
            "Finished, not cleanly: none",
        ]
        assert tree == [f"{sweep['id']}  sweep [daily]  due {sweep['run_at']}"]
