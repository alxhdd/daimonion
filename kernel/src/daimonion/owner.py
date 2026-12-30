"""The owner side: where the owner comes in, through the dashboard and the console.

Written from spec/owner.hhhop.

It is an application of its own, on a port of its own, and nothing of the agent
side is served here. Every request must carry the owner key. A namespace is
read with its owner login, which Postgres lets read and nothing else, so no
address here can change anything even by mistake.

The dashboard and the console are both clients of these addresses and have the
same power: a rule about what the owner may see is written once, here.
"""

import hmac
import uuid
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from typing import Any

from starlette.applications import Starlette
from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send

from daimonion.queue import ItemId, ItemLine, Queue, UnknownItem
from daimonion.store.database import StoreUnavailable
from daimonion.store.place import ProjectId, SessionId
from daimonion.store.projects import ProjectRegistry, Session, UnknownProject, UnknownSession
from daimonion.store.setup import Namespace
from daimonion.store.transcripts import (
    CallId,
    OutputNotKept,
    Piece,
    SessionFigures,
    Transcripts,
    Turn,
    UnknownCall,
)

LIST_LIMIT = 200  # the most lines one list answers with

Json = dict[str, Any]

_NO_FIGURES = SessionFigures()


class UnknownNamespace(Exception):
    def __init__(self, namespace: str) -> None:
        super().__init__(f"this instance has no namespace {namespace}")
        self.namespace = namespace


class OwnerSide:
    """What the owner can ask the kernel. So far every answer is a reading."""

    def __init__(
        self,
        registry: ProjectRegistry,
        transcripts: Mapping[Namespace, Transcripts],
        queues: Mapping[Namespace, Queue],
    ) -> None:
        # `transcripts` and `queues` are each opened with their namespace's owner login.
        self._registry = registry
        self._transcripts = transcripts
        self._queues = queues

    def _namespace(self, name: str) -> tuple[Namespace, Transcripts]:
        namespace = Namespace(name)
        if namespace not in self._transcripts:
            raise UnknownNamespace(name)
        return namespace, self._transcripts[namespace]

    async def projects(self, namespace: str) -> Json:
        """Every project of the namespace, the one with the newest activity first."""
        name, transcripts = self._namespace(namespace)
        projects = await self._registry.projects_in(name)
        sessions = await self._registry.all_sessions(name)
        figures = await transcripts.figures([session.id for session in sessions])

        counts: dict[ProjectId | None, int] = {}
        latest: dict[ProjectId | None, datetime] = {}
        for session in sessions:
            if session.parent is None:
                counts[session.project] = counts.get(session.project, 0) + 1
            # A child's activity is its project's too.
            arrived = figures.get(session.id, _NO_FIGURES).last_activity
            newest = latest.get(session.project)
            if arrived is not None and (newest is None or arrived > newest):
                latest[session.project] = arrived

        lines = [
            {
                "id": str(project.id),
                "remotes": list(project.remotes),
                "roots": list(project.roots),
                "created_at": project.created_at.isoformat(),
                "sessions": counts.get(project.id, 0),
                "last_activity": _time(latest.get(project.id)),
            }
            for project in sorted(
                projects,
                # Those with activity first, newest first; then the rest, newest first.
                key=lambda project: (
                    project.id in latest,
                    latest.get(project.id, project.created_at),
                ),
                reverse=True,
            )
        ]
        return {
            "projects": lines,
            "outside": counts.get(None, 0),
            "outside_last_activity": _time(latest.get(None)),
        }

    async def sessions(self, namespace: str, project: ProjectId | None, start: int) -> list[Json]:
        """The sessions of a project, or with None those outside any repository."""
        name, transcripts = self._namespace(namespace)
        if project is not None:
            await self._registry.project(project, [name])
        everything = await self._registry.all_sessions(name)
        listed = [s for s in everything if s.project == project and s.parent is None]
        figures = await transcripts.figures([session.id for session in listed])
        children: dict[SessionId, int] = {}
        for session in everything:
            if session.parent is not None:
                children[session.parent] = children.get(session.parent, 0) + 1

        def newest_first(session: Session) -> tuple[bool, datetime]:
            arrived = figures.get(session.id, _NO_FIGURES).last_activity
            return arrived is not None, arrived or session.created_at

        listed.sort(key=newest_first, reverse=True)
        return [
            _session_line(
                session, figures.get(session.id, _NO_FIGURES), children.get(session.id, 0), None
            )
            for session in listed[start : start + LIST_LIMIT]
        ]

    async def transcript(self, namespace: str, session: SessionId, start: int) -> Json:
        """A session's turns in order, with every call's line and no output."""
        name, transcripts = self._namespace(namespace)
        held = await self._registry.session(session, [name])
        children = await self._registry.children_of(session, [name])
        figures = (await transcripts.figures([session])).get(session, _NO_FIGURES)

        started_by = None
        if held.parent is not None:
            parent = await self._registry.session(held.parent, [name])
            started = await transcripts.started(parent.id)
            started_by = started.get(_below(parent, held))
        # A call's line names the child session it started by the kernel's id.
        child_ids = {_below(held, child): child.id for child in children}

        turns = await transcripts.turns(session, start, LIST_LIMIT)
        before = [] if start else await transcripts.before(session)
        more = figures.turns > start + LIST_LIMIT
        return {
            "session": _session_line(held, figures, len(children), started_by),
            "before": [_piece(piece, child_ids) for piece in before],
            "turns": [_turn(turn, child_ids) for turn in turns],
            "more_from": start + LIST_LIMIT if more else None,
        }

    async def one_output(self, namespace: str, call: CallId) -> Json:
        _, transcripts = self._namespace(namespace)
        output = await transcripts.output(call)
        return {"call": str(output.call), "size": output.size, "body": output.body}

    async def queue(self, namespace: str) -> Json:
        """What the queue holds that is still to run, or did not run cleanly."""
        name, _ = self._namespace(namespace)
        listing = await self._queues[name].listing(LIST_LIMIT)
        return {
            "queued": [_item(line) for line in listing.queued],
            "running": [_item(line) for line in listing.running],
            "failed": [_item(line) for line in listing.failed],
            "unclean": [_item(line) for line in listing.unclean],
            "stuck": [_item(line) for line in listing.stuck],
        }

    async def queue_tree(self, namespace: str, item: ItemId) -> list[Json]:
        """An item's whole tree, whatever state its items are in, parents before children."""
        name, _ = self._namespace(namespace)
        return [_item(line) for line in await self._queues[name].tree(item)]


def _below(parent: Session, child: Session) -> str:
    """A child session as its parent's store names it."""
    return child.host_session.removeprefix(parent.host_session + "/")


def _time(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()


def _item(line: ItemLine) -> Json:
    return {
        "id": str(line.id),
        "kind": line.kind,
        "key": line.key,
        "state": line.state,
        "created_at": line.created_at.isoformat(),
        "run_at": line.run_at.isoformat(),
        "attempts": line.attempts,
        "parent": None if line.parent is None else str(line.parent),
        "claimed_by": line.claimed_by,
        "finished_at": _time(line.finished_at),
        "error": line.error,
        "stuck": line.stuck,
    }


def _session_line(
    session: Session, figures: SessionFigures, children: int, started_by: CallId | None
) -> Json:
    return {
        "id": str(session.id),
        "project": None if session.project is None else str(session.project),
        "origin": {"host": session.origin.host, "machine": session.origin.machine},
        "started_at": session.created_at.isoformat(),
        "parent": None if session.parent is None else str(session.parent),
        "started_by": None if started_by is None else str(started_by),
        "turns": figures.turns,
        "last_activity": _time(figures.last_activity),
        "not_understood": figures.not_understood,
        "children": children,
    }


def _piece(piece: Piece, child_ids: Mapping[str, SessionId]) -> Json:
    call = None
    if piece.call is not None:
        child = child_ids.get(piece.call.child) if piece.call.child else None
        call = {
            "id": str(piece.call.id),
            "tool": piece.call.tool,
            "input": piece.call.input,
            "failed": piece.call.failed,
            "size": piece.call.size,
            "output": piece.call.output,
            "child": None if child is None else str(child),
        }
    return {"kind": piece.kind, "said_at": _time(piece.said_at), "text": piece.text, "call": call}


def _turn(turn: Turn, child_ids: Mapping[str, SessionId]) -> Json:
    return {
        "id": str(turn.id),
        "opened_at": _time(turn.opened_at),
        "arrived_at": turn.arrived_at.isoformat(),
        "from_owner": turn.from_owner,
        "message": turn.message,
        "pieces": [_piece(piece, child_ids) for piece in turn.pieces],
    }


# The addresses


def create_owner_app(side: OwnerSide, key: str) -> ASGIApp:
    """The owner side's whole application, behind the key check."""

    def answering(
        ask: Callable[[Request], Awaitable[Any]],
    ) -> Callable[[Request], Awaitable[Response]]:
        async def answer(request: Request) -> Response:
            try:
                return JSONResponse(await ask(request))
            except OutputNotKept as error:
                return JSONResponse({"error": str(error), "state": error.state}, 404)
            except (
                UnknownNamespace,
                UnknownProject,
                UnknownSession,
                UnknownCall,
                UnknownItem,
            ) as error:
                return _error(404, str(error))
            except _BadRequest as error:
                return _error(400, str(error))
            except StoreUnavailable:
                return _error(503, "Daimonion's memory cannot be reached right now")

        return answer

    async def projects(request: Request) -> Any:
        return await side.projects(request.path_params["namespace"])

    async def sessions(request: Request) -> Any:
        named: str = request.path_params["project"]
        project = None
        if named != "none":
            if (id := _uuid(named)) is None:
                raise UnknownProject(ProjectId(uuid.UUID(int=0)))
            project = ProjectId(id)
        return await side.sessions(request.path_params["namespace"], project, _start(request))

    async def transcript(request: Request) -> Any:
        if (id := _uuid(request.path_params["session"])) is None:
            raise UnknownSession(SessionId(uuid.UUID(int=0)))
        return await side.transcript(
            request.path_params["namespace"], SessionId(id), _start(request)
        )

    async def one_output(request: Request) -> Any:
        if (id := _uuid(request.path_params["call"])) is None:
            raise UnknownCall(CallId(uuid.UUID(int=0)))
        return await side.one_output(request.path_params["namespace"], CallId(id))

    async def queue(request: Request) -> Any:
        return await side.queue(request.path_params["namespace"])

    async def queue_tree(request: Request) -> Any:
        if (id := _uuid(request.path_params["item"])) is None:
            raise UnknownItem(ItemId(uuid.UUID(int=0)))
        return await side.queue_tree(request.path_params["namespace"], ItemId(id))

    app = Starlette(
        routes=[
            Route("/owner/{namespace}/projects", answering(projects)),
            Route("/owner/{namespace}/projects/{project}/sessions", answering(sessions)),
            Route("/owner/{namespace}/sessions/{session}/transcript", answering(transcript)),
            Route("/owner/{namespace}/outputs/{call}", answering(one_output)),
            Route("/owner/{namespace}/queue", answering(queue)),
            Route("/owner/{namespace}/queue/{item}", answering(queue_tree)),
        ]
    )
    return RequireOwnerKey(app, key)


class RequireOwnerKey:
    """Refuses a request without the owner key before any other code sees it."""

    def __init__(self, app: ASGIApp, key: str) -> None:
        self._app = app
        self._key = key.encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self._app(scope, receive, send)
            return
        if scope["type"] != "http":
            return
        scheme, _, given = Headers(scope=scope).get("authorization", "").partition(" ")
        # Compared in a time that does not depend on how much of the key is right.
        if scheme.lower() != "bearer" or not hmac.compare_digest(given.strip().encode(), self._key):
            refusal = JSONResponse(
                {"error": "the owner key is required"}, 401, headers={"WWW-Authenticate": "Bearer"}
            )
            await refusal(scope, receive, send)
            return
        await self._app(scope, receive, send)


class _BadRequest(ValueError):
    pass


def _start(request: Request) -> int:
    given = request.query_params.get("from", "0")
    if not given.isdigit():
        raise _BadRequest("from must be a whole number, 0 or more")
    return int(given)


def _uuid(text: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(text)
    except ValueError:
        return None


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status)
