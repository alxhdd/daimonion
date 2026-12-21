"""Reading raw entries: what an outside agent's own session store holds, made the same for all.

Written from spec/capture.hhhop.

The machine sends what the outside agent produced, unparsed. The kernel has one
reader per outside agent. A reader is given one raw entry and says what it
holds; it keeps nothing between entries and touches no database, so it can be
tested on text alone and run again on the same entry at any time.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

FindingKind = Literal[
    "opens_turn",  # a message that starts a turn: text
    "reply",  # what the model said: text
    "call",  # a tool call: call, tool, input
    "result",  # a call's result: call, failed, size, and output or the file it awaits
    "output",  # the output of a result that arrived without it: file, output
    "agent_summary",  # the outside agent's own summary, made when it compacted: text
    "notice",  # text the outside agent or one of its hooks put into the session: text
    "starts_child",  # a call started a child session: call, child
    "nothing",  # understood, and deliberately not kept
]


@dataclass(frozen=True)
class RawEntry:
    """One piece of an outside agent's session store, exactly as it was on the machine."""

    # 'transcript' for the session file itself, otherwise the file's path
    # below the session's own folder.
    file: str
    # Its place in that file, counted in lines from 0; 0 for a file sent whole.
    position: int
    # The SHA-256 of raw, in hexadecimal: the entry's own id.
    key: str
    # The line or the file, as text. None when it was too large to send.
    raw: str | None
    # Its size on the machine, in bytes.
    size: int


@dataclass(frozen=True)
class Finding:
    """One thing a reader found in a raw entry. Which fields are set depends on the kind."""

    kind: FindingKind
    # The outside agent's own time, when the entry gives one.
    said_at: datetime | None = None
    # Exactly the text in the entry: nothing trimmed, shortened or replaced.
    text: str | None = None
    # The outside agent's id for a call.
    call: str | None = None
    tool: str | None = None
    input: str | None = None
    failed: bool | None = None
    # The output's size in bytes, when the entry says it or holds the output.
    size: int | None = None
    output: str | None = None
    # For a result without its output, and for the output itself: the file of
    # the session's store the output is in.
    file: str | None = None
    # For starts_child: the child session, as the store names it below the
    # parent's own folder.
    child: str | None = None


class Reader(Protocol):
    def read(self, entry: RawEntry) -> list[Finding] | None:
        """What the entry holds, or None when its shape is not known.

        Never an empty list: an entry understood and not kept gives one
        finding of kind nothing. The model's private reasoning is never in a
        finding.
        """
        ...


class NoReader(Exception):
    def __init__(self, host: str) -> None:
        super().__init__(f"the kernel has no reader for {host}")
        self.host = host


def reader_for(host: str) -> Reader:
    """The reader for an outside agent, by the name its adapter sends."""
    # Imported here so that a reader is loaded only when its agent is used.
    if host == "claude-code":
        from daimonion.readers.claude_code import ClaudeCodeReader

        return ClaudeCodeReader()
    raise NoReader(host)
