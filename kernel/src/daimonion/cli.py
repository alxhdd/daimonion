"""The owner's command line: set up, make and revoke tokens, and start the kernel."""

import argparse
import asyncio
import logging
import sys

import uvicorn
from psycopg.errors import UndefinedTable

from daimonion.character import SheetTooLong, read_character, set_character
from daimonion.service import running_app
from daimonion.settings import NAMESPACES, MissingSetting, read_admin, read_settings
from daimonion.store.database import StoreUnavailable
from daimonion.store.setup import (
    DatabaseUnavailable,
    EmptyPassword,
    MigrationFailed,
    NamespaceSetup,
    SetupFailed,
)
from daimonion.tokens import MachineHasToken, create_token, revoke_token


def main() -> None:
    parser = argparse.ArgumentParser(prog="daimonion", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("setup", help="create or update the databases and logins")

    serve = commands.add_parser("serve", help="start the kernel")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8787)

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

    arguments = parser.parse_args()
    try:
        if arguments.command == "setup":
            _setup()
        elif arguments.command == "serve":
            asyncio.run(_serve(arguments.host, arguments.port))
        elif arguments.command == "character":
            if arguments.action == "set":
                set_character(read_admin(), arguments.name, arguments.voice, arguments.instructions)
            _show_character()
        elif arguments.action == "create":
            _create_token(arguments.machine)
        else:
            _revoke_token(arguments.machine)
    except (
        DatabaseUnavailable,
        EmptyPassword,
        MachineHasToken,
        MigrationFailed,
        MissingSetting,
        SetupFailed,
        SheetTooLong,
        StoreUnavailable,
    ) as error:
        sys.exit(f"daimonion: {error}")
    except UndefinedTable:
        sys.exit("daimonion: the databases are not set up yet; run: daimonion setup")


def _setup() -> None:
    settings = read_settings()
    setup = NamespaceSetup(read_admin())
    setup.create_shared_store(settings.tokens_password, settings.registry_password)
    for namespace, password in settings.namespace_passwords.items():
        setup.create_namespace(namespace, password)
        print(f"The namespace {namespace} is ready.")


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


async def _serve(host: str, port: int) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    async with running_app(read_settings()) as app:
        await uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_config=None)).serve()
