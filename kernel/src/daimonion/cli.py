"""The owner's command line: set up, make and revoke tokens, read back, and start the kernel."""

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
import uuid

import uvicorn
from psycopg.errors import UndefinedTable

from daimonion import console
from daimonion.character import SheetTooLong, read_character, set_character
from daimonion.queue import ItemId, ItemNotRemovable, UnknownItem, remove_item
from daimonion.service import running_app, running_worker
from daimonion.settings import (
    NAMESPACES,
    MissingSetting,
    read_admin,
    read_owner_port,
    read_settings,
)
from daimonion.store.database import StoreUnavailable
from daimonion.store.setup import (
    DatabaseUnavailable,
    EmptyPassword,
    MigrationFailed,
    Namespace,
    NamespaceSetup,
    SetupFailed,
)
from daimonion.store.transcripts import read_output_setting, set_output_setting
from daimonion.supervisor import AlreadyRunning, Supervisor, only_one, parent_gone
from daimonion.tokens import MachineHasToken, create_token, revoke_token


def main() -> None:
    parser = argparse.ArgumentParser(prog="daimonion", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("setup", help="create or update the databases and logins")

    # `serve` is the supervisor: it starts `faces` and `worker` as processes of
    # their own and keeps them running. The other two can be run by hand.
    for name, text in (
        ("serve", "start the kernel: the faces and the worker, kept running"),
        ("faces", "serve the agent side and the owner side alone (serve starts this)"),
    ):
        serve = commands.add_parser(name, help=text)
        serve.add_argument("--host", default="127.0.0.1")
        serve.add_argument("--port", type=int, default=8787)
        # The owner side has a port of its own and is offered to this server only.
        # Inside a container that is 0.0.0.0, with the port published to 127.0.0.1.
        serve.add_argument("--owner-host", default="127.0.0.1")
        serve.add_argument("--owner-port", type=int, default=None)
    commands.add_parser("worker", help="run the queue's work alone (serve starts this)")

    token = commands.add_parser("token", help="make or revoke a machine's token")
    actions = token.add_subparsers(dest="action", required=True)
    for action, text in (("create", "make a token, shown once"), ("revoke", "stop a token")):
        actions.add_parser(action, help=text).add_argument("machine", help="your name for it")

    character = commands.add_parser("character", help="show or change the character sheet")
    sheet = character.add_subparsers(dest="action", required=True)
    sheet.add_parser("show", help="print the sheet as it is now")
    change = sheet.add_parser("set", help="change the parts named; the others stay as they are")
    change.add_argument("--name", help="what the assistant is called")
    change.add_argument("--voice", help="how it speaks, in a few lines")
    change.add_argument("--instructions", help="how to work with you, whatever the task")

    # What the owner side answers, for the console as for the dashboard.
    def reading(name: str, text: str) -> argparse.ArgumentParser:
        command = commands.add_parser(name, help=text)
        command.add_argument("--namespace", default="personal")
        return command

    reading("projects", "list a namespace's projects")
    sessions = reading("sessions", "list a project's sessions")
    sessions.add_argument("project", help="a project's id, or none for outside any repository")
    sessions.add_argument("--from", dest="start", type=int, default=0)
    transcript = reading("transcript", "show a session's transcript")
    transcript.add_argument("session", help="a session's id")
    transcript.add_argument("--from", dest="start", type=int, default=0)
    reading("output", "show one tool output").add_argument("call", help="a tool call's id")

    queue = reading("queue", "list what is queued, running, failed and stuck")
    queue.add_argument("item", nargs="?", help="an item's id, to show the tree it belongs to")
    queue.add_argument(
        "--remove",
        action="store_true",
        help="remove the item named: one that failed, was replaced, or was done after an error",
    )

    output = commands.add_parser("tool-output", help="show or change what tool output is kept")
    setting = output.add_subparsers(dest="action", required=True)
    setting.add_parser("show", help="print the setting as it is now").add_argument(
        "--namespace", default="personal"
    )
    keep = setting.add_parser("set", help="change the parts named; the others stay as they are")
    keep.add_argument("--namespace", default="personal")
    keep.add_argument("--keep", choices=["all", "what-matters", "none"])
    keep.add_argument("--limit", type=int, metavar="BYTES", help="always kept up to this size")

    arguments = parser.parse_args()
    try:
        if arguments.command == "setup":
            _setup()
        elif arguments.command == "serve":
            sys.exit(_supervise(arguments))
        elif arguments.command == "faces":
            owner_port = arguments.owner_port or read_owner_port()
            asyncio.run(_serve(arguments.host, arguments.port, arguments.owner_host, owner_port))
        elif arguments.command == "worker":
            asyncio.run(_work())
        elif arguments.command == "queue":
            if arguments.remove:
                _remove_item(arguments)
            elif arguments.item:
                _print(console.show_queue_tree(arguments.namespace, arguments.item))
            else:
                _print(console.show_queue(arguments.namespace))
        elif arguments.command == "projects":
            _print(console.show_projects(arguments.namespace))
        elif arguments.command == "sessions":
            _print(console.show_sessions(arguments.namespace, arguments.project, arguments.start))
        elif arguments.command == "transcript":
            _print(console.show_transcript(arguments.namespace, arguments.session, arguments.start))
        elif arguments.command == "output":
            _print(console.show_output(arguments.namespace, arguments.call))
        elif arguments.command == "tool-output":
            _tool_output(arguments)
        elif arguments.command == "character":
            if arguments.action == "set":
                set_character(read_admin(), arguments.name, arguments.voice, arguments.instructions)
            _show_character()
        elif arguments.action == "create":
            _create_token(arguments.machine)
        else:
            _revoke_token(arguments.machine)
    except (
        AlreadyRunning,
        DatabaseUnavailable,
        EmptyPassword,
        ItemNotRemovable,
        UnknownItem,
        MachineHasToken,
        MigrationFailed,
        MissingSetting,
        SetupFailed,
        SheetTooLong,
        StoreUnavailable,
        console.OwnerSideRefused,
    ) as error:
        sys.exit(f"daimonion: {error}")
    except UndefinedTable:
        sys.exit("daimonion: the databases are not set up yet; run: daimonion setup")


def _setup() -> None:
    settings = read_settings()
    setup = NamespaceSetup(read_admin())
    setup.create_shared_store(settings.tokens_password, settings.registry_password)
    for namespace, password in settings.namespace_passwords.items():
        setup.create_namespace(namespace, password, settings.owner_passwords[namespace])
        print(f"The namespace {namespace} is ready.")


def _print(lines: list[str]) -> None:
    print("\n".join(lines))


def _tool_output(arguments: argparse.Namespace) -> None:
    namespace = Namespace(arguments.namespace)
    if namespace not in NAMESPACES:
        sys.exit(f"daimonion: this instance has no namespace {namespace}")
    if arguments.action == "set":
        if arguments.limit is not None and arguments.limit < 0:
            sys.exit("daimonion: the limit is a number of bytes, 0 or more")
        keep = arguments.keep.replace("-", "_") if arguments.keep else None
        set_output_setting(read_admin(), namespace, keep, arguments.limit)
    setting = read_output_setting(read_admin(), namespace)
    said = {
        "all": "everything is kept",
        "what_matters": f"output over {setting.limit} bytes is discarded after 30 days",
        "none": "no output is stored",
    }
    print(f"Tool output in {namespace}: {setting.keep.replace('_', '-')} ({said[setting.keep]}).")
    print(f"Limit: {setting.limit} bytes.")


def _remove_item(arguments: argparse.Namespace) -> None:
    namespace = Namespace(arguments.namespace)
    if namespace not in NAMESPACES:
        sys.exit(f"daimonion: this instance has no namespace {namespace}")
    try:
        item = ItemId(uuid.UUID(arguments.item or ""))
    except ValueError:
        sys.exit("daimonion: --remove needs the id of one item")
    removed = remove_item(read_admin(), namespace, item)
    print(f"Removed item {removed.id} ({removed.kind}, {removed.state}).")


def _show_character() -> None:
    sheet = read_character(read_admin())
    if sheet is None:
        print("No character sheet is set yet. Set one with: daimonion character set")
        return
    print(f"Name: {sheet.name}")
    print(f"Voice: {sheet.voice or '(not set)'}")
    print(f"Standing instructions: {sheet.instructions or '(not set)'}")


def _create_token(machine: str) -> None:
    token = create_token(read_admin(), machine, NAMESPACES)
    # The explanation goes to stderr, so the token alone can be piped or captured.
    print(f"The token for {machine}, shown only this once:", file=sys.stderr)
    print(token)


def _revoke_token(machine: str) -> None:
    if not revoke_token(read_admin(), machine):
        sys.exit(f"daimonion: {machine} has no token in use")
    print(f"The token for {machine} no longer works.")


def _log() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")


def _supervise(arguments: argparse.Namespace) -> int:
    """The main process: start the faces and the worker, and keep them running."""
    _log()
    # Read here only to refuse a start that cannot work: a missing setting ends
    # it with its name, before any process is started and started again.
    read_settings()
    python = [sys.executable, "-m", "daimonion"]
    faces = [
        *python,
        "faces",
        *("--host", arguments.host),
        *("--port", str(arguments.port)),
        *("--owner-host", arguments.owner_host),
        *("--owner-port", str(arguments.owner_port or read_owner_port())),
    ]
    # One supervisor per agent port: a second `serve` for the same port is
    # refused here, before it starts anything. Another instance on this
    # machine, on ports of its own, is not in the way.
    with only_one(f"port-{arguments.port}"):
        return Supervisor({"faces": faces, "worker": [*python, "worker"]}).run()


async def _serve(host: str, port: int, owner_host: str, owner_port: int) -> None:
    """The faces process: the agent side and the owner side."""
    _log()
    async with running_app(read_settings()) as running:
        servers = [
            uvicorn.Server(uvicorn.Config(running.agent, host=host, port=port, log_config=None))
        ]
        if running.owner is not None:
            servers.append(
                uvicorn.Server(
                    uvicorn.Config(running.owner, host=owner_host, port=owner_port, log_config=None)
                )
            )

        async def leave_with_parent() -> None:
            await parent_gone()
            for server in servers:
                server.should_exit = True

        watching = asyncio.create_task(leave_with_parent())
        try:
            await serve_together(*servers)
        finally:
            watching.cancel()


async def _work() -> None:
    """The worker process: runs what is on every namespace's queue."""
    _log()
    async with running_worker(read_settings()) as worker:
        loop = asyncio.get_running_loop()
        for wanted in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(wanted, worker.stop)

        async def leave_with_parent() -> None:
            await parent_gone()
            worker.stop()

        watching = asyncio.create_task(leave_with_parent())
        try:
            await worker.run()
        finally:
            watching.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watching


async def serve_together(*servers: uvicorn.Server) -> None:
    """Run several servers in one process until one of them stops, then stop the rest.

    Each server listens for the signal that ends the process, and only the
    last one to start is sure to hear it. So nothing is left to that: when
    any one stops, for whatever reason, the others are told to.
    """

    async def serve(server: uvicorn.Server) -> None:
        try:
            await server.serve()
        finally:
            for other in servers:
                other.should_exit = True

    await asyncio.gather(*(serve(server) for server in servers))
