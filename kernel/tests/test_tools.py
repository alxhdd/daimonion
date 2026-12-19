"""The whole path, as a host takes it: a real kernel over HTTP, from remember to recall."""

from collections.abc import Callable

import httpx2
import pytest

from daimonion.settings import Settings
from daimonion.store.setup import AdminConnection
from daimonion.tokens import MachineHasToken, create_token, revoke_token
from over_http import call, running_kernel, text_of

pytestmark = pytest.mark.anyio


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
        assert text_of(said) == "Remembered as a fact, general: We deploy on Thursdays"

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


async def test_text_no_database_can_hold_is_refused_for_what_it_is(
    settings: Settings, fresh_token: Callable[[], tuple[str, str]]
) -> None:
    _, token = fresh_token()
    async with running_kernel(settings) as address:
        result = await call(address, token, "codex", "remember", {"text": "a\x00b"})
        assert result.is_error and "cannot be stored" in text_of(result)
        found = await call(address, token, "codex", "recall", {"question": "a\x00b"})
        assert text_of(found) == "Nothing in memory is close to that."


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
