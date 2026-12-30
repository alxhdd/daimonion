"""A real kernel over HTTP, and a host calling it: what the tests of the whole path share."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import anyio
import httpx2
import uvicorn
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import CallToolResult, Implementation, TextContent

from daimonion.service import running_app, running_worker
from daimonion.settings import Settings


@asynccontextmanager
async def running_kernel(settings: Settings) -> AsyncGenerator[str]:
    """A kernel on a free port, for as long as the block lasts. Yields its address."""
    async with running_both(settings) as (agent, _):
        yield agent


@asynccontextmanager
async def running_both(settings: Settings) -> AsyncGenerator[tuple[str, str]]:
    """A kernel serving both sides, each on a free port. Yields the agent side's
    address and the owner side's.

    A worker runs beside the two servers, in this process, so that what the
    faces put on the queue is run as it is in a real kernel. It is woken by
    the queue's notifications; its own look is kept short for the tests.
    """
    async with (
        running_app(settings) as running,
        running_worker(settings, poll=0.2, stop_seconds=5) as worker,
    ):
        assert running.owner is not None, "these tests need an owner key in the settings"
        servers = [
            uvicorn.Server(uvicorn.Config(app, port=0, log_level="warning"))
            for app in (running.agent, running.owner)
        ]
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(worker.run)
            for server in servers:
                tasks.start_soon(server.serve)
            with anyio.fail_after(10):
                while not all(server.started for server in servers):
                    await anyio.sleep(0.01)
            agent, owner = (
                f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
                for server in servers
            )
            yield agent, owner
            worker.stop()
            for server in servers:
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
