"""The reader for Claude Code.

Written from spec/capture.hhhop.

Claude Code's session format is internal and changes between versions. What is
below was seen in version 2.1 in December 2026. A line whose shape is not
listed here is reported as not understood, never read by resemblance: it then
waits in the inbox, counted, until this file knows it.

What tells the kinds of line apart:

  type "user"
    isCompactSummary true                      the agent's own summary
    content holds tool_result blocks           one result each
    origin.kind "human", or isSidechain true   opens a turn
    anything else (isMeta, a command's own     a notice, when it holds text
    output, a notification, a peer's message)
  type "assistant"
    isApiErrorMessage true                     a notice: the program wrote it, not the model
    a text block                               a reply
    a tool_use block                           a call
    a thinking or redacted_thinking block      nothing: private reasoning is not kept
  type "system"                                a notice, when content is text
  type "attachment"                            a notice, when it holds text or content as text
  the types in _STATE                          nothing: the program's own state

A file beside the session:

  tool-results/<name>                          the output a result is waiting for
  subagents/.../<agent>.meta.json              which call started that child session

A result whose output was too large for the session file says so in two ways,
both read here: toolUseResult.persistedOutputPath, and a tool_result whose text
opens with the <persisted-output> line naming the file.
"""

import json
import re
from datetime import datetime
from typing import Any, cast

from daimonion.reading import Finding, RawEntry

# Lines that only record the program's own state. Some repeat what the model
# was sent, reasoning included, which is one more reason they are not kept.
_STATE = frozenset(
    {
        "agent-name", "ai-title", "api-request", "api-request-blob", "api-request-route",
        "api-request-shape", "artifact-autoreact-ledger", "atis-latch", "bridge-session",
        "call-started", "cost-state", "custom-title", "data-flow-incomplete",
        "data-flow-records", "derived-from", "file-history-delta", "file-history-snapshot",
        "fork-context-ref", "frame-link", "last-prompt", "mode", "permission-mode", "pr-link",
        "queue-operation", "session-owner", "summary", "tools-used",
    }
)  # fmt: skip

_PERSISTED = re.compile(
    r"<persisted-output>\nOutput too large \([^)\n]*\)\. "
    r"Full output saved to: [^\n]*/(tool-results/[^/\n]+)\n"
)

Json = dict[str, Any]


class ClaudeCodeReader:
    def read(self, entry: RawEntry) -> list[Finding] | None:
        if entry.raw is None:
            # Too large to send: there is nothing to read, and nothing to wait for.
            return [Finding("nothing")]
        if entry.file == "transcript":
            return _line(entry.raw)
        if entry.file.startswith("tool-results/"):
            return [Finding("output", file=entry.file, output=entry.raw)]
        if entry.file.startswith("subagents/") and entry.file.endswith(".meta.json"):
            return _meta(entry.file, entry.raw)
        return None


def _line(raw: str) -> list[Finding] | None:
    if not raw.strip():
        return [Finding("nothing")]
    try:
        line = _object(json.loads(raw))
    except ValueError:
        return None
    if line is None:
        return None
    kind = line.get("type")
    said_at = _time(line.get("timestamp"))
    if kind == "user":
        return _user(line, said_at)
    if kind == "assistant":
        return _assistant(line, said_at)
    if kind == "system":
        content = line.get("content")
        return [Finding("notice", said_at, content) if isinstance(content, str) else _NOTHING]
    if kind == "attachment":
        return _attachment(line, said_at)
    if kind in _STATE:
        return [_NOTHING]
    return None


_NOTHING = Finding("nothing")


def _user(line: Json, said_at: datetime | None) -> list[Finding] | None:
    message = _object(line.get("message"))
    if message is None:
        return None
    content = message.get("content")
    blocks = _blocks(content)
    if blocks is None:
        return None

    kinds = {block.get("type") for block in blocks}
    if "tool_result" in kinds:
        if not kinds <= {"tool_result", "text", "image"}:
            return None
        persisted = _object(line.get("toolUseResult")) or {}
        found: list[Finding] = []
        for block in blocks:
            if block.get("type") == "tool_result":
                result = _result(block, persisted.get("persistedOutputPath"), said_at)
                if result is None:
                    return None
                found.append(result)
            elif isinstance(block.get("text"), str):
                # Text the program put beside a result, never the owner's.
                found.append(Finding("notice", said_at, block["text"]))
        return found

    if not kinds <= {"text", "image", "document"}:
        return None
    text = _text(content, blocks)
    if text is None:
        return None
    if line.get("isCompactSummary") is True:
        return [Finding("agent_summary", said_at, text)]
    origin = _object(line.get("origin"))
    typed = origin is not None and origin.get("kind") == "human"
    # In a child session the prompts are the parent model's. They open a turn
    # all the same, and the store records it as not the owner's.
    if (typed or line.get("isSidechain") is True) and line.get("isMeta") is not True:
        return [Finding("opens_turn", said_at, text)]
    return [Finding("notice", said_at, text) if text else _NOTHING]


def _result(block: Json, persisted_path: object, said_at: datetime | None) -> Finding | None:
    call = block.get("tool_use_id")
    if not isinstance(call, str) or not call:
        return None
    failed = block.get("is_error") is True
    content = block.get("content")
    if content is None:
        return Finding("result", said_at, call=call, failed=failed, size=0)
    parts = _blocks(content)
    if parts is None:
        return None
    if isinstance(content, str):
        output = content
    elif all(part.get("type") == "text" and isinstance(part.get("text"), str) for part in parts):
        output = "\n".join(part["text"] for part in parts)
    else:
        # Pictures and the like: kept as the outside agent recorded them.
        output = json.dumps(content, ensure_ascii=False)

    if isinstance(persisted_path, str) and "/tool-results/" in persisted_path:
        file = "tool-results/" + persisted_path.rpartition("/tool-results/")[2]
        return Finding("result", said_at, call=call, failed=failed, file=file)
    if isinstance(content, str) and (match := _PERSISTED.match(content)) is not None:
        return Finding("result", said_at, call=call, failed=failed, file=match[1])
    return Finding(
        "result", said_at, call=call, failed=failed, size=len(output.encode()), output=output
    )


def _assistant(line: Json, said_at: datetime | None) -> list[Finding] | None:
    message = _object(line.get("message"))
    blocks = None if message is None else _blocks(message.get("content"))
    if blocks is None:
        return None
    by_program = line.get("isApiErrorMessage") is True
    found: list[Finding] = []
    for block in blocks:
        kind = block.get("type")
        if kind == "text" and isinstance(block.get("text"), str):
            found.append(Finding("notice" if by_program else "reply", said_at, block["text"]))
        elif kind == "tool_use":
            call, tool = block.get("id"), block.get("name")
            if not isinstance(call, str) or not call or not isinstance(tool, str):
                return None
            given = json.dumps(block.get("input"), ensure_ascii=False)
            found.append(Finding("call", said_at, call=call, tool=tool, input=given))
        elif kind in ("thinking", "redacted_thinking"):
            found.append(_NOTHING)
        else:
            return None
    return found or [_NOTHING]


def _attachment(line: Json, said_at: datetime | None) -> list[Finding] | None:
    attachment = _object(line.get("attachment"))
    if attachment is None:
        return None
    for name in ("text", "content"):
        if isinstance(attachment.get(name), str) and attachment[name]:
            return [Finding("notice", said_at, attachment[name])]
    return [_NOTHING]


def _meta(file: str, raw: str) -> list[Finding] | None:
    try:
        meta = _object(json.loads(raw))
    except ValueError:
        return None
    if meta is None or not isinstance(meta.get("agentType"), str):
        return None
    call = meta.get("toolUseId")
    if not isinstance(call, str) or not call:
        # Started by the program itself and not by a call, in a workflow for example.
        return [_NOTHING]
    return [Finding("starts_child", call=call, child=file.removesuffix(".meta.json"))]


def _blocks(content: object) -> list[Json] | None:
    """A message's content as blocks; a plain text is no block. None for any other shape."""
    if isinstance(content, str):
        return []
    if not isinstance(content, list):
        return None
    blocks = cast("list[object]", content)
    if not all(isinstance(block, dict) for block in blocks):
        return None
    return cast("list[Json]", blocks)


def _text(content: object, blocks: list[Json]) -> str | None:
    if isinstance(content, str):
        return content
    texts = [block.get("text") for block in blocks if block.get("type") == "text"]
    if not all(isinstance(text, str) for text in texts):
        return None
    return "\n".join(cast("list[str]", texts))


def _time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _object(value: object) -> Json | None:
    return cast(Json, value) if isinstance(value, dict) else None
