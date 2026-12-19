"""A session from its start, as a host and its hook take it: a real kernel over HTTP."""

import uuid
from collections.abc import Callable
from typing import Any

import httpx2
import pytest
from mcp import Client
from mcp.client.context import ClientRequestContext
from mcp.client.streamable_http import streamable_http_client
from mcp.types import Implementation, ListRootsResult, Root
from pydantic import FileUrl

from daimonion.character import set_character
from daimonion.settings import Settings
from daimonion.store.setup import AdminConnection
from over_http import call, running_kernel, text_of

pytestmark = pytest.mark.anyio

SHOP = {"root": "/code/shop", "remote": "git@github.com:me/shop.git"}
BLOG = {"root": "/code/blog", "remote": "git@github.com:me/blog.git"}


async def start(
    address: str, token: str, source: str = "startup", host_session: str | None = None, **place: Any
) -> dict[str, Any]:
    """What the adapter's session-start hook does: announce the session, get the handover."""
    body = {
        "host": "claude-code",
        "host_session": host_session or uuid.uuid4().hex,
        "source": source,
        "folder": place.get("root") or "/tmp",
        "root": None,
        "main_root": None,
        "remote": None,
        **place,
    }
    async with httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"}) as http:
        answer = await http.post(f"{address}/hooks/session-start", json=body)
    assert answer.status_code == 200, answer.text
    return answer.json()


async def test_a_memory_reaches_the_next_session_in_its_project_and_no_other(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        shop = await start(address, token, **SHOP)
        assert shop["text"].endswith("Daimonion remembers nothing for this session yet.")

        said = {"text": "The shop API listens on 8787", "session": shop["session"]}
        kept = await call(address, token, "claude-code", "remember", said)
        assert (
            text_of(kept) == "Remembered as a fact, for this project: The shop API listens on 8787"
        )
        taste = {"text": "Tabs, not spaces", "kind": "preference", "session": shop["session"]}
        kept = await call(address, token, "claude-code", "remember", taste)
        assert text_of(kept) == "Remembered as a preference, general: Tabs, not spaces"

        # Another host, another clone of the same repository: the same project.
        next_there = await start(address, token, root="/src/shop", remote=SHOP["remote"])
        assert next_there["project"] == shop["project"]
        assert "8787" in next_there["text"] and "Tabs" in next_there["text"]

        elsewhere = await start(address, token, **BLOG)
        assert elsewhere["project"] != shop["project"]
        assert "8787" not in elsewhere["text"] and "Tabs" in elsewhere["text"]

        outside = await start(address, token)
        assert outside["project"] is None
        assert "8787" not in outside["text"] and "Tabs" in outside["text"]


async def test_the_handover_opens_with_the_ids_then_the_character_sheet(
    admin: AdminConnection, settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    set_character(admin, name="Kisuke", voice="Dry.", instructions="Ask before deleting anything.")
    async with running_kernel(settings) as address:
        first = await start(address, token, **SHOP)
        await call(
            address,
            token,
            "claude-code",
            "remember",
            {"text": "Deploys are on Thursdays", "kind": "decision", "session": first["session"]},
        )
        handed = await start(address, token, **SHOP)

    namespace = next(iter(settings.namespace_passwords))
    lines = handed["text"].splitlines()
    assert lines[0] == (
        f"Daimonion: this session is in the namespace {namespace}. "
        f"Session id: {handed['session']}. Project id: {handed['project']}."
    )
    sheet, memories = (
        lines.index("How to work with the owner:"),
        lines.index("Decisions, newest first:"),
    )
    assert lines[sheet + 1] == "Ask before deleting anything."
    assert sheet < memories
    # The host keeps its own voice: the name and the voice are not handed over.
    assert "Kisuke" not in handed["text"] and "Dry." not in handed["text"]


async def test_a_resumed_session_is_handed_only_what_is_new(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        mine = await start(address, token, host_session="mine", **SHOP)
        resumed = await start(address, token, "resume", "mine", **SHOP)
        assert resumed["session"] == mine["session"] and resumed["text"] == ""

        # A session resumed that the kernel never saw start gets everything, ids first.
        unseen = await start(address, token, "resume", "from-before", **SHOP)
        assert unseen["text"].startswith("Daimonion: this session is in the namespace")

        # Noted in another session of the same project.
        other = await start(address, token, **SHOP)
        note = {"text": "The staging database is shop_staging", "session": other["session"]}
        await call(address, token, "codex", "remember", note)

        resumed = await start(address, token, "resume", "mine", **SHOP)
        assert resumed["text"].splitlines() == [
            "New in memory since this session was last given it:",
            resumed["text"].splitlines()[1],
        ]
        assert "shop_staging" in resumed["text"]

        compacted = await start(address, token, "compact", "mine", **SHOP)
        assert compacted["session"] == mine["session"]
        assert compacted["text"].startswith("Daimonion: this session is in the namespace")


async def test_without_an_id_the_hosts_folder_names_the_project(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()

    async def remember_from(address: str, folder: str, text: str, mode: str) -> str:
        """Call remember as a host that can say which folder it is working in."""

        async def roots(context: ClientRequestContext) -> ListRootsResult:
            return ListRootsResult(roots=[Root(uri=FileUrl(f"file://{folder}"))])

        headers = {"Authorization": f"Bearer {token}"}
        async with httpx2.AsyncClient(headers=headers) as http:
            transport = streamable_http_client(f"{address}/mcp", http_client=http)
            info = Implementation(name="claude-code", version="1")
            async with Client(
                transport, client_info=info, mode=mode, list_roots_callback=roots
            ) as client:
                return text_of(await client.call_tool("remember", {"text": text}))

    async with running_kernel(settings) as address:
        shop = await start(address, token, **SHOP)
        for mode in ("auto", "legacy"):
            line = await remember_from(address, "/code/shop/api/src", f"Said in {mode}", mode)
            assert line == f"Remembered as a fact, for this project: Said in {mode}"
        line = await remember_from(address, "/code/unknown", "Said nowhere known", "auto")
        assert line == "Remembered as a fact, general: Said nowhere known"

        handed = await start(address, token, **SHOP)
        assert handed["project"] == shop["project"]
        assert "Said in auto" in handed["text"] and "Said in legacy" in handed["text"]


async def test_an_id_that_names_nothing_is_not_an_error(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        shop = await start(address, token, **SHOP)
        for garbled in ("not-an-id", str(uuid.uuid7())):
            said = {"text": f"With the id {garbled}", "session": garbled, "scope": "project"}
            line = text_of(await call(address, token, "codex", "remember", said))
            assert line == (
                f"Remembered as a fact, general: With the id {garbled} "
                "(Daimonion could not tell which project this call is from, so it is general.)"
            )
        # The project's own id is enough when the session's is lost.
        said = {"text": "By the project id", "project": shop["project"]}
        line = text_of(await call(address, token, "codex", "remember", said))
        assert line == "Remembered as a fact, for this project: By the project id"


async def test_the_same_words_for_two_projects_are_two_memories(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        shop, blog = await start(address, token, **SHOP), await start(address, token, **BLOG)
        note = {"text": "CI runs on every push"}
        first = await call(address, token, "codex", "remember", note | {"session": shop["session"]})
        again = await call(address, token, "codex", "remember", note | {"session": shop["session"]})
        other = await call(address, token, "codex", "remember", note | {"session": blog["session"]})
        assert text_of(first) == text_of(other) != text_of(again)
        assert text_of(again) == "That was already in memory, so nothing new was added."


async def test_the_hook_address_refuses_what_it_cannot_read_and_whom_it_does_not_know(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address, httpx2.AsyncClient() as http:
        url, known = f"{address}/hooks/session-start", {"Authorization": f"Bearer {token}"}
        good = {"host": "claude-code", "host_session": "s", "folder": "/code/shop"}

        assert (await http.post(url, json=good)).status_code == 401
        assert (await http.post(url, json=good, headers=known)).status_code == 200
        unreadable: list[Any] = [
            [],
            good | {"host": ""},
            good | {"folder": "code/shop"},
            good | {"root": 7},
            good | {"host_session": "a\x00b"},
            {"host": "claude-code"},
        ]
        for bad in unreadable:
            assert (await http.post(url, json=bad, headers=known)).status_code == 400
        assert (await http.post(url, content=b"{", headers=known)).status_code == 400
        # Half of a character pair: JSON can carry it and no database can hold it.
        broken = b'{"host": "claude-code", "host_session": "a\\ud800b", "folder": "/code/shop"}'
        assert (await http.post(url, content=broken, headers=known)).status_code == 400
        # A reason for starting that this kernel does not know is a fresh start.
        odd = await http.post(url, json=good | {"source": "teleport"}, headers=known)
        assert odd.status_code == 200 and odd.json()["text"].startswith("Daimonion:")
