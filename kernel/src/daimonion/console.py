"""The console's reading commands: clients of the owner side.

Written from the foot of spec/owner.hhhop.

`daimonion projects`, `sessions`, `transcript`, `output` and `queue` ask the owner side
over HTTP, with the owner key, and print what comes back in plain lines. They
never open a database: the console has exactly the power the dashboard has.
"""

import json
import urllib.error
import urllib.request
from typing import Any
from urllib.parse import quote

from daimonion.settings import OWNER_KEY_VARIABLE, read_owner_key, read_owner_url

_SECONDS = 30


class OwnerSideRefused(Exception):
    """The owner side could not be asked, or answered with an error."""


def ask(path: str) -> Any:
    """What the owner side answers at a path below /owner."""
    key = read_owner_key()
    if key is None:
        raise OwnerSideRefused(f"{OWNER_KEY_VARIABLE} is not set, or is too short to be a key")
    url = read_owner_url() + "/owner/" + path
    if not url.startswith(("http://", "https://")):
        raise OwnerSideRefused("the owner side's address must start with http:// or https://")
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}"})  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=_SECONDS) as answer:  # noqa: S310
            return json.loads(answer.read())
    except urllib.error.HTTPError as error:
        try:
            said = json.loads(error.read()).get("error")
        except ValueError, AttributeError:
            said = None
        raise OwnerSideRefused(said or f"the owner side answered {error.code}") from error
    except (OSError, ValueError) as error:
        raise OwnerSideRefused(
            f"the owner side could not be reached at {read_owner_url()}"
        ) from error


def show_projects(namespace: str) -> list[str]:
    answer = ask(f"{quote(namespace)}/projects")
    lines: list[str] = []
    for project in answer["projects"]:
        # A project has no name yet: it is shown by its first remote, or its newest folder.
        shown = (project["remotes"] or project["roots"] or ["(no remote, no folder)"])[0]
        lines.append(
            f"{project['id']}  {shown}  "
            f"{_count(project['sessions'], 'session')}, {_last(project['last_activity'])}"
        )
    if answer["outside"]:
        lines.append(
            f"none  (outside any repository)  {_count(answer['outside'], 'session')}, "
            f"{_last(answer['outside_last_activity'])}"
        )
    return lines or ["No projects yet."]


def show_sessions(namespace: str, project: str, start: int) -> list[str]:
    answer = ask(f"{quote(namespace)}/projects/{quote(project, safe='')}/sessions?from={start}")
    lines = [_session_line(session) for session in answer]
    return lines or ["No sessions here."]


def show_transcript(namespace: str, session: str, start: int) -> list[str]:
    answer = ask(f"{quote(namespace)}/sessions/{quote(session, safe='')}/transcript?from={start}")
    lines = [_session_line(answer["session"])]
    if answer["session"]["parent"]:
        lines.append(f"A child session of {answer['session']['parent']}.")
    for piece in answer["before"]:
        lines += _piece_lines(piece)
    for turn in answer["turns"]:
        who = "Owner" if turn["from_owner"] else "Parent model"
        lines += ["", f"{who}, {turn['opened_at'] or turn['arrived_at']}:", turn["message"]]
        for piece in turn["pieces"]:
            lines += _piece_lines(piece)
    if answer["more_from"] is not None:
        lines += ["", f"There are more turns: --from {answer['more_from']}"]
    return lines


def show_output(namespace: str, call: str) -> list[str]:
    return [ask(f"{quote(namespace)}/outputs/{quote(call, safe='')}")["body"]]


def show_queue(namespace: str) -> list[str]:
    """What is queued, running, failed and stuck on the namespace's queue."""
    answer = ask(f"{quote(namespace)}/queue")
    lines: list[str] = []
    for title, group in (
        ("Stuck", "stuck"),
        ("Running", "running"),
        ("Queued", "queued"),
        ("Failed", "failed"),
        ("Finished, not cleanly", "unclean"),
    ):
        items = answer[group]
        lines.append(f"{title}: {len(items) or 'none'}")
        lines += ["  " + _item_line(item) for item in items]
    return lines


def show_queue_tree(namespace: str, item: str) -> list[str]:
    """An item's tree: what added it and what it added, each a step further in."""
    answer = ask(f"{quote(namespace)}/queue/{quote(item, safe='')}")
    beneath: dict[str | None, list[dict[str, Any]]] = {}
    for line in answer:
        beneath.setdefault(line["parent"], []).append(line)
    lines: list[str] = []

    def show(line: dict[str, Any], depth: int) -> None:
        lines.append("  " * depth + _item_line(line))
        for child in beneath.get(line["id"], []):
            show(child, depth + 1)

    # The first line is the tree's first ancestor.
    show(answer[0], 0)
    return lines


def _item_line(item: dict[str, Any]) -> str:
    line = f"{item['id']}  {item['kind']}"
    if item["key"]:
        line += f" [{item['key']}]"
    state = item["state"]
    if state == "pending":
        line += f"  due {item['run_at']}"
    elif state == "running" and item["claimed_by"]:
        line += f"  running on {item['claimed_by']}"
    else:
        line += f"  {state} {item['finished_at']}"
    if item["attempts"] > 1 or (state == "pending" and item["attempts"]):
        line += f", {_count(item['attempts'], 'attempt')}"
    if item["stuck"]:
        line += ", stuck"
    if item["error"]:
        line += f": {item['error']}"
    return line


def _session_line(session: dict[str, Any]) -> str:
    line = (
        f"{session['id']}  {session['origin']['host']} on {session['origin']['machine']}  "
        f"{_count(session['turns'], 'turn')}, {_last(session['last_activity'])}"
    )
    if session["children"]:
        line += f", {_count(session['children'], 'child session')}"
    if session["not_understood"]:
        line += f", {_count(session['not_understood'], 'entry')} not understood"
    return line


def _piece_lines(piece: dict[str, Any]) -> list[str]:
    call = piece["call"]
    if call is None:
        label = {"reply": "Reply", "agent_summary": "Agent's own summary", "notice": "Notice"}
        return ["", f"{label.get(piece['kind'], piece['kind'])}:", piece["text"] or ""]
    if call["failed"] is None:
        outcome = "no result yet"
    else:
        outcome = "failed" if call["failed"] else "done"
        if call["size"] is not None:
            outcome += f", {call['size']} bytes"
        outcome += {
            "kept": f"; output: daimonion output {call['id']}",
            "discarded": "; output discarded",
            "never_kept": "; output not kept",
            "none": "",
        }.get(call["output"], "")
    lines = ["", f"Call {call['tool']} ({outcome}):", call["input"]]
    if call["child"]:
        lines.append(f"Started the child session {call['child']}.")
    return lines


def _count(number: int, noun: str) -> str:
    plural = "entries" if noun == "entry" else noun + "s"
    return f"{number} {noun if number == 1 else plural}"


def _last(moment: str | None) -> str:
    return f"last activity {moment}" if moment else "nothing arrived yet"
