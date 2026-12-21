"""The reader for Claude Code, on raw entries made up for the purpose.

The files in tests/raw are in the shape Claude Code writes and hold nothing
from a real session.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from daimonion.readers.claude_code import ClaudeCodeReader
from daimonion.reading import Finding, NoReader, RawEntry, reader_for
from daimonion.store.transcripts import key_of

RAW = Path(__file__).with_name("raw")


def lines_of(name: str) -> list[str]:
    return (RAW / name).read_text().splitlines()


def entry(raw: str | None, file: str = "transcript", position: int = 0) -> RawEntry:
    return RawEntry(file, position, key_of(raw or ""), raw, len((raw or "").encode()))


def read(raw: str | None, file: str = "transcript") -> list[Finding] | None:
    return ClaudeCodeReader().read(entry(raw, file))


def kinds(name: str) -> list[list[str] | None]:
    return [
        None if (found := read(line)) is None else [finding.kind for finding in found]
        for line in lines_of(name)
    ]


def test_a_session_is_read_line_by_line_into_what_each_line_holds() -> None:
    assert kinds("claude_code_session.jsonl") == [
        ["nothing"],  # the program's own state
        ["notice"],  # what a hook put into the session
        ["opens_turn"],
        ["nothing"],  # private reasoning
        ["reply", "call"],
        ["result"],
        ["reply"],
        ["nothing"],  # a system line without text
        ["opens_turn"],
        ["call", "call", "call"],
        ["result"],
        ["result"],
        ["result"],
        ["notice"],  # a command's own output is not the owner's words
        ["agent_summary"],
        ["notice"],  # written by the program, not said by the model
        ["reply"],
    ]


def test_the_text_of_a_finding_is_exactly_the_text_in_the_entry() -> None:
    lines = lines_of("claude_code_session.jsonl")
    (opened,) = read(lines[2]) or []
    # Not trimmed: the spaces before and the line break after are the owner's.
    assert opened == Finding(
        "opens_turn",
        datetime(2026, 12, 20, 10, 0, 1, tzinfo=UTC),
        "  How many lines are in notes.txt?\n",
    )
    reply, call = read(lines[4]) or []
    assert reply.text == "I will count them."
    assert (call.call, call.tool) == ("toolu_made_up_1", "Bash")
    assert json.loads(call.input or "") == {"command": "wc -l notes.txt"}
    # A picture beside the words does not change the words.
    (with_picture,) = read(lines[8]) or []
    assert with_picture.text == "Now list the folder, and ask a helper to check it."


def test_private_reasoning_is_in_no_finding() -> None:
    for name in ("claude_code_session.jsonl", "claude_code_child.jsonl"):
        for line in lines_of(name):
            for finding in read(line) or []:
                assert "private thought" not in repr(finding)


def test_a_result_says_whether_it_failed_and_how_large_its_output_is() -> None:
    lines = lines_of("claude_code_session.jsonl")
    (small,) = read(lines[5]) or []
    assert small == Finding(
        "result",
        small.said_at,
        call="toolu_made_up_1",
        failed=False,
        size=11,
        output="3 notes.txt",
    )
    # Too large for the session file: the result names the file it waits for,
    # and holds neither the output nor the preview of it.
    (spilled,) = read(lines[10]) or []
    assert (spilled.call, spilled.failed, spilled.output) == ("toolu_made_up_2", False, None)
    assert spilled.file == "tool-results/bmadeup01.txt"
    (failed,) = read(lines[11]) or []
    assert failed.failed is True and failed.output == "No such file: /nowhere"
    (in_blocks,) = read(lines[12]) or []
    assert in_blocks.failed is False and in_blocks.output == "The folder is fine."


def test_the_spilled_output_is_known_by_its_first_line_when_no_field_names_it() -> None:
    line = json.loads(lines_of("claude_code_session.jsonl")[10])
    del line["toolUseResult"]
    (spilled,) = read(json.dumps(line)) or []
    assert spilled.file == "tool-results/bmadeup01.txt" and spilled.output is None


def test_the_files_beside_a_session_are_an_output_and_a_child_sessions_start() -> None:
    assert read("a.txt\nb.txt\n", "tool-results/bmadeup01.txt") == [
        Finding("output", file="tool-results/bmadeup01.txt", output="a.txt\nb.txt\n")
    ]
    meta = json.dumps({"agentType": "general-purpose", "toolUseId": "toolu_made_up_4"})
    assert read(meta, "subagents/agent-amadeup1.meta.json") == [
        Finding("starts_child", call="toolu_made_up_4", child="subagents/agent-amadeup1")
    ]
    # Started by the program itself and by no call: understood, nothing to keep.
    by_program = json.dumps({"agentType": "workflow", "description": "made up"})
    assert read(by_program, "subagents/workflows/wf_1/agent-a2.meta.json") == [Finding("nothing")]


def test_in_a_child_session_the_parent_models_prompt_opens_a_turn() -> None:
    assert kinds("claude_code_child.jsonl") == [["opens_turn"], ["reply"]]


@pytest.mark.parametrize(
    "raw",
    [
        "not json at all",
        "[1, 2, 3]",
        json.dumps({"type": "a-kind-of-line-from-next-year", "text": "hello"}),
        json.dumps({"type": "user", "message": {"role": "user", "content": 7}}),
        json.dumps({"type": "user", "message": {"content": [{"type": "hologram"}]}}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "hologram"}]}}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "tool_use"}]}}),
        json.dumps({"type": "user", "message": {"content": [{"type": "tool_result"}]}}),
    ],
)
def test_a_shape_the_reader_does_not_know_is_not_understood(raw: str) -> None:
    assert read(raw) is None


def test_a_file_the_reader_does_not_expect_is_not_understood() -> None:
    assert read("anything", "notes/whatever.txt") is None
    assert read("{not json", "subagents/agent-a1.meta.json") is None


def test_an_entry_too_large_to_send_is_understood_and_holds_nothing() -> None:
    assert read(None) == [Finding("nothing")]
    assert read(None, "tool-results/bmadeup02.txt") == [Finding("nothing")]


def test_the_same_entry_read_twice_gives_the_same_findings() -> None:
    for line in lines_of("claude_code_session.jsonl"):
        assert read(line) == read(line)


def test_an_outside_agent_without_a_reader_is_refused_by_name() -> None:
    with pytest.raises(NoReader) as refused:
        reader_for("some-other-agent")
    assert refused.value.host == "some-other-agent"
