"""Projects and sessions: which repository a session is in, and how a later call finds it again.

Written from spec/projects.hhhop.

The list is the kernel's, kept in the shared database: nothing is written into
a repository. Everything here is add-only. When a fact changes, a newer row
says so and the old one stays.
"""

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, NewType
from urllib.parse import urlsplit

from daimonion.store.database import Connection, Database
from daimonion.store.place import Origin, ProjectId, SessionId
from daimonion.store.setup import Namespace

Remote = NewType("Remote", str)

# Any number will do, as long as every announcement asks for the same one.
_ANNOUNCE_LOCK = 0x50524F4A

# The port each way of reaching a remote uses when none is written. Leaving
# these out is what makes "ssh://host:22/x" and "host:x" the same address.
_USUAL_PORTS = {"ssh": 22, "git": 9418, "http": 80, "https": 443}

# The short form git accepts for ssh, "host:path", once any "user@" is gone.
# A host of one letter is a Windows drive, and so is anything with a backslash.
_SCP_LIKE = re.compile(r"(?P<host>[^@/:\\]{2,}):(?P<path>[^\\]+)")


@dataclass(frozen=True)
class Project:
    id: ProjectId
    namespace: Namespace
    created_at: datetime
    remotes: tuple[Remote, ...]
    # Its folders, each as "machine: path", newest first.
    roots: tuple[str, ...] = ()


@dataclass(frozen=True)
class Session:
    id: SessionId
    created_at: datetime
    namespace: Namespace
    project: ProjectId | None
    origin: Origin
    # For a child session (a subagent's work): the session it was started from.
    parent: SessionId | None = None
    # The outside agent's own id for it.
    host_session: str = ""
    # Not stored, and no part of what makes two sessions equal: whether the
    # announcement that returned this session is the one that added it.
    first_seen: bool = field(default=False, compare=False)


@dataclass(frozen=True)
class Announcement:
    """What a host's session-start hook reports. Read from the machine, never from a model."""

    host: str
    host_session: str
    folder: str
    root: str | None
    main_root: str | None
    remote: str | None
    # For a child session: the host's own id for its parent. Left out by the
    # session-start hook; given by a transcript delivery.
    parent_host_session: str | None = None


class NotARemote(ValueError):
    def __init__(self) -> None:
        # The address is left out on purpose: it may carry a password.
        super().__init__("this cannot be read as a git remote address")


class UnknownSession(Exception):
    def __init__(self, session: SessionId) -> None:
        super().__init__(f"no session {session} is held for this caller")
        self.session = session


class UnknownProject(Exception):
    def __init__(self, project: ProjectId) -> None:
        super().__init__(f"no project {project} is held for this caller")
        self.project = project


def tidy(address: str) -> Remote:
    """One spelling for every way of writing the same remote address.

    "https://github.com/a/b.git", "git@github.com:a/b" and "ssh://git@github.com/a/b/"
    all become "github.com/a/b". A user name or password in the address is dropped.
    """
    address = address.strip()
    if "://" in address:
        try:
            parts = urlsplit(address)
            host, port, path = parts.hostname, parts.port, parts.path
        except ValueError as error:
            raise NotARemote from error
        if parts.scheme.lower() not in _USUAL_PORTS or not host:
            # A path on this machine names a repository only here.
            raise NotARemote
        if port is not None and port != _USUAL_PORTS[parts.scheme.lower()]:
            host = f"{host}:{port}"
    else:
        # Whatever stands before the last "@" ahead of the path is a user name,
        # perhaps with a password: dropped before anything else looks at it.
        before_path, slash, rest = address.partition("/")
        address = before_path.rpartition("@")[2] + slash + rest
        match = _SCP_LIKE.fullmatch(address)
        if match is None:
            raise NotARemote
        host, path = match["host"], match["path"]

    path = path.strip("/").removesuffix(".git").rstrip("/")
    if not host or not path:
        raise NotARemote
    # The path keeps its case: some servers tell "Repo" and "repo" apart.
    return Remote(f"{host.lower()}/{path}")


class ProjectRegistry:
    """The list of projects and sessions, across every namespace."""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def announce(self, namespace: Namespace, machine: str, report: Announcement) -> Session:
        """A session has started, resumed or been compacted: find its project and return it.

        The same host session announced again is the same session. A
        repository seen for the first time becomes a project.
        """
        try:
            remote = tidy(report.remote) if report.remote else None
        except NotARemote:
            # An address that cannot be read leaves the repository known by its folder.
            remote = None
        # Made here and not in `work`, so that doing the work twice adds nothing twice.
        new_session = SessionId(uuid.uuid7())
        new_project = ProjectId(uuid.uuid7())
        new_parent = SessionId(uuid.uuid7())

        async def work(conn: Connection) -> Session:
            # One announcement at a time, until the transaction ends. Two
            # sessions that open the same new repository at the same moment
            # would otherwise each look, find nothing, and add a project.
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_ANNOUNCE_LOCK,))

            cursor = await conn.execute(
                _SELECT_SESSION
                + " WHERE namespace = %s AND machine = %s AND host = %s AND host_session = %s",
                (namespace, machine, report.host, report.host_session),
            )
            if (row := await cursor.fetchone()) is not None:
                return _session(row)

            parent = None
            if report.parent_host_session is not None:
                # A child session is in its parent's project, wherever it ran.
                # A parent the kernel has never heard of is added first, at
                # the same place.
                cursor = await conn.execute(
                    _SELECT_SESSION
                    + " WHERE namespace = %s AND machine = %s AND host = %s AND host_session = %s",
                    (namespace, machine, report.host, report.parent_host_session),
                )
                if (row := await cursor.fetchone()) is not None:
                    held = _session(row)
                    parent, project = held.id, held.project
                else:
                    parent = new_parent
                    project = await _place(conn, namespace, machine, report, remote, new_project)
                    await _add_session(
                        conn, parent, namespace, project, machine, report.host,
                        report.parent_host_session, None,
                    )  # fmt: skip
            else:
                project = await _place(conn, namespace, machine, report, remote, new_project)

            await _add_session(
                conn, new_session, namespace, project, machine, report.host,
                report.host_session, parent,
            )  # fmt: skip
            cursor = await conn.execute(_SELECT_SESSION + " WHERE id = %s", (new_session,))
            row = await cursor.fetchone()
            assert row is not None
            return _session(row)

        session = await self._database.run(work)
        # Judged by the id made above and not inside `work`, which may be done
        # twice: the second time would find the session it had just added.
        return replace(session, first_seen=session.id == new_session)

    async def session(self, id: SessionId, namespaces: Sequence[Namespace]) -> Session:
        """The session with this id, whichever machine asks, if the caller may use its namespace."""

        async def work(conn: Connection) -> Session | None:
            cursor = await conn.execute(
                _SELECT_SESSION + " WHERE id = %s AND namespace = ANY(%s)", (id, list(namespaces))
            )
            row = await cursor.fetchone()
            return None if row is None else _session(row)

        found = await self._database.run(work)
        if found is None:
            raise UnknownSession(id)
        return found

    async def project(self, id: ProjectId, namespaces: Sequence[Namespace]) -> Project:
        """The project with this id, if the caller may use its namespace."""

        async def work(conn: Connection) -> Project | None:
            return await _project(conn, id, namespaces)

        found = await self._database.run(work)
        if found is None:
            raise UnknownProject(id)
        return found

    async def project_at(
        self, machine: str, folder: str, namespaces: Sequence[Namespace]
    ) -> Project | None:
        """The project a folder on a machine belongs to, or None.

        It is the project whose recorded root is the folder itself or the
        nearest folder above it.
        """
        path = PurePosixPath(folder)
        # The folder and every folder above it, by whole names: "/a/b" is
        # above "/a/b/c" and not above "/a/bc".
        candidates = [str(path), *(str(parent) for parent in path.parents)]

        async def work(conn: Connection) -> Project | None:
            # For each of those folders its newest row; then the deepest folder
            # among those the caller may see. A folder that belongs to another
            # namespace is passed over, not stopped at.
            cursor = await conn.execute(
                "SELECT DISTINCT ON (r.path) r.path, r.project_id, p.namespace"
                "  FROM project_roots r JOIN projects p ON p.id = r.project_id"
                " WHERE r.machine = %s AND r.path = ANY(%s) ORDER BY r.path, r.id DESC",
                (machine, candidates),
            )
            mine = [row for row in await cursor.fetchall() if row[2] in namespaces]
            if not mine:
                return None
            _, nearest, _ = max(mine, key=lambda row: len(row[0]))
            return await _project(conn, nearest, namespaces)

        return await self._database.run(work)

    async def projects_in(self, namespace: Namespace) -> list[Project]:
        """For the owner side: every project of a namespace, with its remotes and its roots."""

        async def work(conn: Connection) -> list[Project]:
            cursor = await conn.execute(_SELECT_PROJECT + " WHERE p.namespace = %s", (namespace,))
            return [_as_project(row) for row in await cursor.fetchall()]

        return await self._database.run(work)

    async def sessions_in(
        self, namespace: Namespace, project: ProjectId | None, start: int, limit: int
    ) -> list[Session]:
        """For the owner side: the sessions of a project, newest first.

        With no project, the sessions outside any repository. Child sessions
        are left out; `children_of` gives them.
        """

        async def work(conn: Connection) -> list[Session] | None:
            if project is not None and await _project(conn, project, [namespace]) is None:
                return None
            cursor = await conn.execute(
                _SELECT_SESSION + " WHERE namespace = %s AND project_id IS NOT DISTINCT FROM %s"
                "   AND parent_id IS NULL ORDER BY id DESC OFFSET %s LIMIT %s",
                (namespace, project, start, limit),
            )
            return [_session(row) for row in await cursor.fetchall()]

        found = await self._database.run(work)
        if found is None:
            assert project is not None
            raise UnknownProject(project)
        return found

    async def all_sessions(self, namespace: Namespace) -> list[Session]:
        """For the owner side: every session of a namespace, child sessions included."""

        async def work(conn: Connection) -> list[Session]:
            cursor = await conn.execute(_SELECT_SESSION + " WHERE namespace = %s", (namespace,))
            return [_session(row) for row in await cursor.fetchall()]

        return await self._database.run(work)

    async def children_of(
        self, session: SessionId, namespaces: Sequence[Namespace]
    ) -> list[Session]:
        """The child sessions started from a session, oldest first."""

        async def work(conn: Connection) -> list[Session] | None:
            cursor = await conn.execute(
                "SELECT 1 FROM sessions WHERE id = %s AND namespace = ANY(%s)",
                (session, list(namespaces)),
            )
            if await cursor.fetchone() is None:
                return None
            cursor = await conn.execute(
                _SELECT_SESSION + " WHERE parent_id = %s AND namespace = ANY(%s) ORDER BY id",
                (session, list(namespaces)),
            )
            return [_session(row) for row in await cursor.fetchall()]

        found = await self._database.run(work)
        if found is None:
            raise UnknownSession(session)
        return found


_SELECT_SESSION = (
    "SELECT id, created_at, namespace, project_id, host, machine, parent_id, host_session"
    " FROM sessions"
)

_SELECT_PROJECT = (
    "SELECT p.id, p.namespace, p.created_at,"
    "       ARRAY(SELECT remote FROM project_remotes r WHERE r.project_id = p.id"
    "              ORDER BY r.created_at, r.remote),"
    # A folder that was later recorded for another project is no longer this one's.
    "       ARRAY(SELECT o.machine || ': ' || o.path FROM project_roots o"
    "              WHERE o.project_id = p.id AND NOT EXISTS ("
    "                    SELECT 1 FROM project_roots n WHERE n.machine = o.machine"
    "                       AND n.path = o.path AND n.id > o.id)"
    "              ORDER BY o.id DESC)"
    "  FROM projects p"
)


def _session(row: tuple[Any, ...]) -> Session:
    id, created_at, namespace, project, host, machine, parent, host_session = row
    return Session(id, created_at, namespace, project, Origin(host, machine), parent, host_session)


def _as_project(row: tuple[Any, ...]) -> Project:
    return Project(row[0], row[1], row[2], tuple(row[3]), tuple(row[4]))


async def _add_session(
    conn: Connection,
    id: SessionId,
    namespace: Namespace,
    project: ProjectId | None,
    machine: str,
    host: str,
    host_session: str,
    parent: SessionId | None,
) -> None:
    await conn.execute(
        "INSERT INTO sessions (id, namespace, project_id, host, machine, host_session, parent_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
        (id, namespace, project, host, machine, host_session, parent),
    )


async def _place(
    conn: Connection,
    namespace: Namespace,
    machine: str,
    report: Announcement,
    remote: Remote | None,
    new_project: ProjectId,
) -> ProjectId | None:
    """The project of the repository a session was started in, added when it is new."""
    if report.root is None:
        return None
    main_root = report.main_root or report.root
    project = await _find(conn, namespace, machine, remote, main_root)
    if project is None:
        project = new_project
        await conn.execute(
            "INSERT INTO projects (id, namespace) VALUES (%s, %s) ON CONFLICT (id) DO NOTHING",
            (project, namespace),
        )
    if remote is not None:
        await conn.execute(
            "INSERT INTO project_remotes (namespace, remote, project_id)"
            " VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
            (namespace, remote, project),
        )
    for path in dict.fromkeys((report.root, main_root)):
        if await _project_of_folder(conn, machine, path) != project:
            await conn.execute(
                "INSERT INTO project_roots (project_id, machine, path) VALUES (%s, %s, %s)",
                (project, machine, path),
            )
    return project


async def _project(
    conn: Connection, id: ProjectId, namespaces: Sequence[Namespace]
) -> Project | None:
    cursor = await conn.execute(
        _SELECT_PROJECT + " WHERE p.id = %s AND p.namespace = ANY(%s)", (id, list(namespaces))
    )
    row = await cursor.fetchone()
    return None if row is None else _as_project(row)


async def _project_of_folder(conn: Connection, machine: str, path: str) -> ProjectId | None:
    """The project this exact folder was most recently recorded for."""
    cursor = await conn.execute(
        "SELECT project_id FROM project_roots WHERE machine = %s AND path = %s"
        " ORDER BY id DESC LIMIT 1",
        (machine, path),
    )
    row = await cursor.fetchone()
    return None if row is None else row[0]


async def _find(
    conn: Connection, namespace: Namespace, machine: str, remote: Remote | None, main_root: str
) -> ProjectId | None:
    """The project a repository already is: by its remote, or else by its folder."""
    if remote is not None:
        cursor = await conn.execute(
            "SELECT project_id FROM project_remotes WHERE namespace = %s AND remote = %s",
            (namespace, remote),
        )
        if (row := await cursor.fetchone()) is not None:
            return row[0]

    at_folder = await _project_of_folder(conn, machine, main_root)
    if at_folder is None:
        return None
    here = await _project(conn, at_folder, [namespace])
    if here is None:
        # The folder belongs to a project of another namespace.
        return None
    if remote is not None and here.remotes:
        # The folder now holds a repository with another address: a new project.
        return None
    # Without a remote the folder is all there is to go by. And a repository
    # that had no remote and has gained one keeps its project.
    return here.id
