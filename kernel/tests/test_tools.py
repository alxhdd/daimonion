"""The whole path, as a host takes it: a real kernel over HTTP, from remember to recall."""

from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

import anyio
import httpx2
import pytest
import uvicorn
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import CallToolResult, Implementation, TextContent

from daimonion.service import running_app
from daimonion.settings import Settings
from daimonion.store.setup import AdminConnection
from daimonion.tokens import MachineHasToken, create_token, revoke_token

pytestmark = pytest.mark.anyio


@asynccontextmanager
async def running_kernel(settings: Settings) -> AsyncGenerator[str]:
    """A kernel on a free port, for as long as the block lasts. Yields its address."""
    async with running_app(settings) as app:
        server = uvicorn.Server(uvicorn.Config(app, port=0, log_level="warning"))
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(server.serve)
            with anyio.fail_after(10):
                while not server.started:
                    await anyio.sleep(0.01)
            port = server.servers[0].sockets[0].getsockname()[1]
            yield f"http://127.0.0.1:{port}"
            server.should_exit = True


async def call(
    address: str, token: str, host: str, tool: str, arguments: dict[str, str], mode: str = "auto"
) -> CallToolResult:
    """Connect as the named host, call one tool and leave."""
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx2.AsyncClient(headers=headers) as http:
        transport = streamable_http_client(f"{address}/mcp", http_client=http)
        info = Implementation(name=host, version="1")
        async with Client(transport, client_info=info, mode=mode) as client:
            return await client.call_tool(tool, arguments)


def text_of(result: CallToolResult) -> str:
    content = result.content[0]
    assert isinstance(content, TextContent)
    return content.text


# "legacy" is the protocol from before July 2026, which hosts may still speak.
@pytest.mark.parametrize("mode", ["auto", "legacy"])
async def test_a_note_crosses_hosts_and_a_restart(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]], mode: str
) -> None:
    machine, token = fresh_token()
    async with running_kernel(settings) as address:
        said = await call(
            address, token, "claude-code", "remember", {"text": "We deploy on Thursdays"}, mode
        )
        assert text_of(said) == "Remembered as a fact: We deploy on Thursdays"

    async with running_kernel(settings) as address:
        found = text_of(
            await call(address, token, "codex", "recall", {"question": "deploy day"}, mode)
        )
        assert found.startswith("- We deploy on Thursdays (fact, ")
        assert found.endswith(f"from claude-code on {machine})")

        nothing = await call(address, token, "codex", "recall", {"question": "carpet"}, mode)
        assert text_of(nothing) == "Nothing in memory is close to that."


async def test_the_same_thing_said_twice_is_one_memory(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        note = {"text": "Tabs, not spaces"}
        await call(address, token, "claude-code", "remember", note)
        again = await call(address, token, "codex", "remember", note)
        assert text_of(again) == "That was already in memory, so nothing new was added."
        found = await call(address, token, "codex", "recall", {"question": "tabs"})
        assert len(text_of(found).splitlines()) == 1


async def test_an_empty_note_is_refused(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        result = await call(address, token, "codex", "remember", {"text": " \n "})
        assert result.is_error
        assert "nothing to remember" in text_of(result)


async def test_a_request_without_a_valid_token_is_refused(
    admin: AdminConnection, settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    machine, token = fresh_token()
    async with running_kernel(settings) as address, httpx2.AsyncClient() as http:

        async def status(authorization: str | None) -> int:
            headers = {} if authorization is None else {"Authorization": authorization}
            return (await http.post(f"{address}/mcp", json={}, headers=headers)).status_code

        assert await status(None) == 401
        assert await status("Bearer dmn_wrong") == 401
        assert await status(f"Basic {token}") == 401
        assert await status(f"Bearer {token}") != 401

        assert revoke_token(admin, machine)
        assert await status(f"Bearer {token}") == 401
        assert (await http.get(f"{address}/health")).status_code == 200


async def test_a_machine_has_one_token_at_a_time(
    admin: AdminConnection, settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    machine, token = fresh_token()
    namespaces = list(settings.namespace_passwords)
    with pytest.raises(MachineHasToken):
        create_token(admin, machine, namespaces)
    revoke_token(admin, machine)
    assert create_token(admin, machine, namespaces) != token
