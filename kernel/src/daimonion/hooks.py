"""What a host's hooks call: plain web requests from the adapter on the owner's machine.

Written from the foot of spec/adapter.hhhop.

A hook is a small command the host runs by itself at a set moment. It is not a
model and speaks no tool protocol, so it gets addresses of its own. They sit
behind the same token check as the tools.
"""

from pathlib import PurePosixPath
from posixpath import normpath
from typing import Any

from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from daimonion.handover import SessionSource
from daimonion.kernel import Kernel
from daimonion.store.database import StoreUnavailable, storable
from daimonion.store.projects import Announcement
from daimonion.tokens import Machine

_SOURCES: tuple[SessionSource, ...] = ("startup", "resume", "clear", "compact", "fork")


class _Unreadable(ValueError):
    """The body of a request is not what the address expects."""


def add_hooks(server: MCPServer, kernel: Kernel) -> None:
    """Give the server the addresses the adapter's hooks call."""

    @server.custom_route("/hooks/session-start", methods=["POST"])
    async def session_start(request: Request) -> Response:  # pyright: ignore[reportUnusedFunction]
        """A session has started: answer with its ids and what to hand it."""
        machine: Machine = request.state.machine
        if len(machine.namespaces) != 1:
            return _error(409, "this machine's token names several namespaces")
        try:
            body: Any = await request.json()
            report, source = _announcement(body)
        except ValueError as error:
            return _error(400, str(error) or "the body is not JSON")
        try:
            handover = await kernel.session_started(
                machine.namespaces[0], machine.name, report, source
            )
        except StoreUnavailable:
            return _error(503, "Daimonion's memory cannot be reached right now")
        return JSONResponse(
            {
                "session": str(handover.session),
                "project": None if handover.project is None else str(handover.project),
                "text": handover.text,
            }
        )


def _announcement(body: Any) -> tuple[Announcement, SessionSource]:
    if not isinstance(body, dict):
        raise _Unreadable("the body must be a JSON object")
    fields: dict[str, Any] = body  # pyright: ignore[reportUnknownVariableType]

    def text(name: str, required: bool = False) -> str | None:
        value = fields.get(name)
        if value is None and not required:
            return None
        if not isinstance(value, str) or not value.strip() or not storable(value):
            raise _Unreadable(f"{name} must be text")
        return value

    def folder(name: str, required: bool = False) -> str | None:
        value = text(name, required)
        if value is not None and not PurePosixPath(value).is_absolute():
            raise _Unreadable(f"{name} must be an absolute path")
        # One spelling per folder, so "/a/b/", "//a/b" and "/a/x/../b" are the same place.
        return None if value is None else "/" + normpath(value).lstrip("/")

    host, host_session, place = (
        text("host", True),
        text("host_session", True),
        folder("folder", True),
    )
    assert host is not None and host_session is not None and place is not None
    given = fields.get("source")
    # A reason this kernel does not know is treated as a fresh start: the
    # session is then given everything, which is the safe side to err on.
    source: SessionSource = given if given in _SOURCES else "startup"
    report = Announcement(
        host, host_session, place, folder("root"), folder("main_root"), text("remote")
    )
    return report, source


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status)
