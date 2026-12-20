"""The list of projects and sessions, against the real shared database."""

import uuid
from collections.abc import Callable

import anyio
import pytest

from daimonion.store.database import Database
from daimonion.store.place import SessionId
from daimonion.store.projects import (
    Announcement,
    NotARemote,
    ProjectRegistry,
    UnknownProject,
    UnknownSession,
    tidy,
)
from daimonion.store.setup import Namespace

pytestmark = pytest.mark.anyio

OTHER = Namespace("t_somebody_elses")


def machine() -> str:
    """A machine nobody else has announced from, so tests cannot meet in a folder."""
    return "test-" + uuid.uuid4().hex[:8]


def said(
    root: str | None = "/code/daimonion",
    remote: str | None = None,
    main_root: str | None = None,
    host_session: str | None = None,
) -> Announcement:
    return Announcement(
        host="claude-code",
        host_session=host_session or uuid.uuid4().hex,
        folder=root or "/tmp",
        root=root,
        main_root=main_root,
        remote=remote,
    )


@pytest.mark.parametrize(
    "address",
    [
        "https://github.com/alxhdd/daimonion.git",
        "https://GitHub.com/alxhdd/daimonion/",
        "https://someone:secret@github.com/alxhdd/daimonion.git",
        "http://github.com:80/alxhdd/daimonion",
        "git@github.com:alxhdd/daimonion.git",
        "ssh://git@github.com/alxhdd/daimonion",
        "ssh://git@github.com:22/alxhdd/daimonion.git",
        "  github.com:alxhdd/daimonion  ",
        "git@github.com:/alxhdd/daimonion.git",
        "someone:secret@github.com:alxhdd/daimonion.git",
    ],
)
def test_every_spelling_of_an_address_is_one_remote(address: str) -> None:
    assert tidy(address) == "github.com/alxhdd/daimonion"


def test_an_unusual_port_is_part_of_the_address() -> None:
    assert tidy("ssh://git@example.org:2222/team/repo.git") == "example.org:2222/team/repo"


@pytest.mark.parametrize(
    "address",
    [
        "",
        "daimonion",
        "/srv/git/daimonion.git",
        "file:///srv/git/x.git",
        "https://",
        "https://:8080/a/b",
        "C:\\Users\\me\\repo",
        "code/notes:old",
    ],
)
def test_what_is_not_an_address_is_refused(address: str) -> None:
    with pytest.raises(NotARemote):
        tidy(address)


def test_a_refused_address_is_not_repeated() -> None:
    with pytest.raises(NotARemote) as refused:
        tidy("https://someone:secret@")
    assert "secret" not in str(refused.value)


async def test_two_clones_of_one_repository_are_one_project(
    registry: Database, namespace: Namespace
) -> None:
    projects = ProjectRegistry(registry)
    laptop = await projects.announce(
        namespace, machine(), said("/code/daimonion", "https://github.com/alxhdd/daimonion.git")
    )
    desktop = await projects.announce(
        namespace, machine(), said("/src/daimonion", "git@github.com:alxhdd/daimonion.git")
    )
    assert laptop.id != desktop.id
    assert laptop.project is not None and laptop.project == desktop.project
    project = await projects.project(laptop.project, [namespace])
    assert project.remotes == ("github.com/alxhdd/daimonion",)


async def test_a_resumed_session_is_the_same_session(
    registry: Database, namespace: Namespace
) -> None:
    projects, laptop = ProjectRegistry(registry), machine()
    first = await projects.announce(namespace, laptop, said(host_session="abc"))
    assert await projects.announce(namespace, laptop, said(host_session="abc")) == first
    assert await projects.session(first.id, [namespace]) == first


async def test_a_session_outside_any_repository_has_no_project(
    registry: Database, namespace: Namespace
) -> None:
    session = await ProjectRegistry(registry).announce(namespace, machine(), said(root=None))
    assert session.project is None


async def test_without_a_remote_the_folder_is_the_project(
    registry: Database, namespace: Namespace
) -> None:
    projects, laptop = ProjectRegistry(registry), machine()
    first = await projects.announce(namespace, laptop, said("/code/notes"))
    again = await projects.announce(namespace, laptop, said("/code/notes"))
    worktree = await projects.announce(
        namespace, laptop, said("/code/notes-fix", main_root="/code/notes")
    )
    elsewhere = await projects.announce(namespace, machine(), said("/code/notes"))
    assert first.project == again.project == worktree.project
    assert elsewhere.project != first.project


async def test_a_repository_that_gains_a_remote_keeps_its_project(
    registry: Database, namespace: Namespace
) -> None:
    projects, laptop = ProjectRegistry(registry), machine()
    before = await projects.announce(namespace, laptop, said("/code/kit"))
    after = await projects.announce(namespace, laptop, said("/code/kit", "git@example.org:me/kit"))
    assert before.project is not None and after.project == before.project
    # And from then on it is known by that remote, on any machine.
    clone = await projects.announce(namespace, machine(), said("/x", "https://example.org/me/kit"))
    assert clone.project == before.project


async def test_a_folder_reused_for_another_repository_is_another_project(
    registry: Database, namespace: Namespace
) -> None:
    projects, laptop = ProjectRegistry(registry), machine()
    old = await projects.announce(namespace, laptop, said("/code/app", "example.org:me/old"))
    new = await projects.announce(namespace, laptop, said("/code/app", "example.org:me/new"))
    assert new.project is not None and new.project != old.project
    # The newest record for the folder wins.
    found = await projects.project_at(laptop, "/code/app/src", [namespace])
    assert found is not None and found.id == new.project


async def test_a_fork_is_another_project(registry: Database, namespace: Namespace) -> None:
    projects = ProjectRegistry(registry)
    theirs = await projects.announce(namespace, machine(), said("/a", "github.com:them/tool"))
    mine = await projects.announce(namespace, machine(), said("/b", "github.com:me/tool"))
    assert theirs.project != mine.project


async def test_a_folder_below_the_root_is_in_the_project(
    registry: Database, namespace: Namespace
) -> None:
    projects, laptop = ProjectRegistry(registry), machine()
    session = await projects.announce(namespace, laptop, said("/code/daimonion"))

    async def at(where: str, folder: str) -> object:
        found = await projects.project_at(where, folder, [namespace])
        return None if found is None else found.id

    assert await at(laptop, "/code/daimonion") == session.project
    assert await at(laptop, "/code/daimonion/kernel/src") == session.project
    # Whole folder names only, and only on the machine it was recorded for.
    assert await at(laptop, "/code/daimonion-draft") is None
    assert await at(laptop, "/code") is None
    assert await at(machine(), "/code/daimonion") is None


async def test_nothing_crosses_into_another_namespace(
    registry: Database, namespace: Namespace
) -> None:
    projects, laptop = ProjectRegistry(registry), machine()
    session = await projects.announce(namespace, laptop, said("/code/daimonion"))
    assert session.project is not None

    with pytest.raises(UnknownSession):
        await projects.session(session.id, [OTHER])
    with pytest.raises(UnknownProject):
        await projects.project(session.project, [OTHER])
    assert await projects.project_at(laptop, "/code/daimonion", [OTHER]) is None
    with pytest.raises(UnknownSession):
        await projects.session(SessionId(uuid.uuid7()), [namespace])


async def test_a_session_is_never_handed_back_to_another_namespace(
    registry: Database, namespace: Namespace, fresh_namespace: Callable[[], str]
) -> None:
    # A machine whose token was changed to another namespace announces a
    # session its host still knows from before.
    projects, laptop, other = ProjectRegistry(registry), machine(), Namespace(fresh_namespace())
    before = await projects.announce(namespace, laptop, said(host_session="kept"))
    after = await projects.announce(other, laptop, said(host_session="kept"))
    assert after.namespace == other and after.id != before.id
    assert after.project != before.project

    # And a folder of the other namespace does not hide the caller's own above it.
    await projects.announce(namespace, laptop, said("/work"))
    await projects.announce(other, laptop, said("/work/client"))
    found = await projects.project_at(laptop, "/work/client/src", [namespace])
    mine = await projects.project_at(laptop, "/work", [namespace])
    assert found is not None and mine is not None and found.id == mine.id


async def test_sessions_opening_a_new_repository_together_get_one_project(
    registry: Database, namespace: Namespace
) -> None:
    projects = ProjectRegistry(registry)
    found: list[object] = []

    async def open_one() -> None:
        session = await projects.announce(
            namespace, machine(), said("/code/new", "example.org:me/brand-new")
        )
        found.append(session.project)

    async with anyio.create_task_group() as together:
        for _ in range(6):
            together.start_soon(open_one)
    assert len(found) == 6 and len(set(found)) == 1
