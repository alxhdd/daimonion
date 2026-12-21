"""What a host's hooks call: plain web requests from the adapter on the owner's machine.

Written from the foot of spec/adapter.hhhop and of spec/capture.hhhop.

A hook is a small command the host runs by itself at a set moment. It is not a
model and speaks no tool protocol, so it gets addresses of its own. They sit
behind the same token check as the tools.
"""

import json
import re
from pathlib import PurePosixPath
from posixpath import normpath
from typing import Any

from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from daimonion.handover import SessionSource
from daimonion.kernel import Delivery, Kernel
from daimonion.reading import RawEntry
from daimonion.store.database import StoreUnavailable, storable
from daimonion.store.projects import Announcement
from daimonion.store.transcripts import key_of
from daimonion.tokens import Machine

# The largest request body the receiving address takes.
DELIVERY_BYTES = 16 * 1024 * 1024

_KEY = re.compile(r"[0-9a-f]{64}")

_SOURCES: tuple[SessionSource, ...] = ("startup", "resume", "clear", "compact", "fork")


class _Unreadable(ValueError):
    """The body of a request is not what the address expects."""


class _TooLarge(Exception):
    """The body of a request is larger than the address takes."""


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

    @server.custom_route("/hooks/transcript", methods=["POST"])
    async def transcript(request: Request) -> Response:  # pyright: ignore[reportUnusedFunction]
        """Part of a session's own store, raw: put it in the inbox and say what was new."""
        machine: Machine = request.state.machine
        if len(machine.namespaces) != 1:
            return _error(409, "this machine's token names several namespaces")
        try:
            delivery = _delivery(json.loads(await _body(request, DELIVERY_BYTES)))
        except _TooLarge:
            return _error(413, f"a delivery may hold at most {DELIVERY_BYTES} bytes")
        except ValueError as error:
            message = str(error) if isinstance(error, _Unreadable) else "the body is not JSON"
            return _error(400, message)
        try:
            received = await kernel.transcript_delivered(
                machine.namespaces[0], machine.name, delivery
            )
        except StoreUnavailable:
            # The adapter keeps its note where it was and sends again later.
            return _error(503, "Daimonion's memory cannot be reached right now")
        return JSONResponse(
            {
                "session": str(received.session),
                "stored": received.stored,
                "already": received.already,
            }
        )


async def _body(request: Request, limit: int) -> bytes:
    """The request's body, refused as soon as it is known to be over the limit."""
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > limit:
        raise _TooLarge
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > limit:
            raise _TooLarge
    return bytes(body)


def _delivery(body: Any) -> Delivery:
    report, _ = _announcement(body)
    fields: dict[str, Any] = body
    adapter = fields.get("adapter")
    given: Any = fields.get("entries")
    if not isinstance(given, list) or not given:
        raise _Unreadable("entries must be a list that is not empty")
    entries = [_entry(entry) for entry in given]  # pyright: ignore[reportUnknownVariableType]
    return Delivery(report, adapter if isinstance(adapter, str) else "", tuple(entries))


def _entry(given: Any) -> RawEntry:
    if not isinstance(given, dict):
        raise _Unreadable("an entry must be a JSON object")
    fields: dict[str, Any] = given  # pyright: ignore[reportUnknownVariableType]
    file, key, raw = fields.get("file"), fields.get("key"), fields.get("raw")
    if not isinstance(file, str) or not file or not storable(file):
        raise _Unreadable("an entry's file must be text")

    def number(name: str) -> int:
        value = fields.get(name)
        # Not isinstance: True is an int to Python and not a number here.
        if type(value) is not int or value < 0:
            raise _Unreadable(f"an entry's {name} must be a whole number, 0 or more")
        return value

    position, size = number("position"), number("size")
    if not isinstance(key, str) or not _KEY.fullmatch(key):
        raise _Unreadable("an entry's key must be a SHA-256 in hexadecimal")
    if raw is not None and not isinstance(raw, str):
        raise _Unreadable("an entry's raw must be text or null")
    # Text the database cannot hold cannot be hashed either; it is stored as
    # an entry nobody could read. Any other text must be what its key says.
    if raw is not None and storable(raw) and key_of(raw) != key:
        raise _Unreadable("an entry's key is not the SHA-256 of its raw text")
    return RawEntry(file, position, key, raw, size)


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
        host,
        host_session,
        place,
        folder("root"),
        folder("main_root"),
        text("remote"),
        text("parent_host_session"),
    )
    return report, source


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status)
