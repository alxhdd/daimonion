"""The supervisor with made-up children: started, started again when they end, stopped together.

The children here are small scripts, since the real ones need a set-up
instance. What is tested is the supervisor's own part.
"""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest

from daimonion.supervisor import AlreadyRunning, only_one

# Starts the supervisor with the children given as JSON, and a short wait before killing.
_SUPERVISE = """
import json, logging, sys
from daimonion.supervisor import Supervisor
logging.basicConfig(level=logging.INFO)
sys.exit(Supervisor(json.loads(sys.argv[1]), kill_seconds=3).run())
"""

# A child that says who it is each time it starts, then runs until told to stop.
_CHILD = """
import os, sys, time
with open(sys.argv[1], "a") as started:
    started.write(str(os.getpid()) + "\\n")
while True:
    time.sleep(0.1)
"""

# A child that stops by itself once the supervisor is gone, as the real ones do.
_WATCHFUL = """
import asyncio, os, sys
from daimonion.supervisor import parent_gone
with open(sys.argv[1], "a") as started:
    started.write(str(os.getpid()) + "\\n")
asyncio.run(parent_gone())
"""


def _pids(started: Path) -> list[int]:
    return [int(line) for line in started.read_text().split()] if started.exists() else []


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _until(holds: object, what: str, seconds: float = 15) -> None:
    deadline = time.monotonic() + seconds
    while not holds():  # pyright: ignore[reportCallIssue]
        assert time.monotonic() < deadline, what
        time.sleep(0.05)


@pytest.fixture
def supervised(tmp_path: Path) -> Iterator[tuple[subprocess.Popen[bytes], Path, Path]]:
    """A supervisor with two children. Yields it and the file each child writes its pid to."""
    files = tmp_path / "faces", tmp_path / "worker"
    children = {
        "faces": [sys.executable, "-c", _CHILD, str(files[0])],
        "worker": [sys.executable, "-c", _WATCHFUL, str(files[1])],
    }
    process = subprocess.Popen([sys.executable, "-c", _SUPERVISE, json.dumps(children)])
    try:
        _until(lambda: _pids(files[0]) and _pids(files[1]), "the children did not start")
        yield process, files[0], files[1]
    finally:
        process.kill()
        process.wait()
        for file in files:
            for pid in _pids(file):
                if _alive(pid):
                    os.kill(pid, signal.SIGKILL)


def test_a_child_that_ends_is_started_again_and_the_other_is_left_alone(
    supervised: tuple[subprocess.Popen[bytes], Path, Path],
) -> None:
    process, faces, worker = supervised
    (first,) = _pids(faces)
    (untouched,) = _pids(worker)

    os.kill(first, signal.SIGKILL)
    _until(lambda: len(_pids(faces)) == 2, "the child was not started again")
    second = _pids(faces)[1]
    assert second != first and _alive(second)
    # The crash of one child is not the other's business.
    assert _pids(worker) == [untouched] and _alive(untouched)
    assert process.poll() is None


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT])
def test_stopping_the_supervisor_stops_every_child(
    supervised: tuple[subprocess.Popen[bytes], Path, Path], stop: signal.Signals
) -> None:
    process, faces, worker = supervised
    children = [*_pids(faces), *_pids(worker)]

    process.send_signal(stop)
    assert process.wait(timeout=10) == 0
    assert not any(_alive(pid) for pid in children)


def test_a_child_whose_supervisor_is_killed_stops_by_itself(
    supervised: tuple[subprocess.Popen[bytes], Path, Path],
) -> None:
    process, _, worker = supervised
    (watchful,) = _pids(worker)

    # Killed outright: the supervisor gets no chance to tell anybody.
    process.kill()
    process.wait()
    _until(lambda: not _alive(watchful), "the child outlived its supervisor")


# Takes the lock for the name given, says so, and holds it until it is killed.
_HOLD = """
import sys, time
from daimonion.supervisor import only_one
with only_one(sys.argv[1]):
    print("held", flush=True)
    time.sleep(60)
"""


def test_a_second_supervisor_for_the_same_name_is_refused_until_the_first_is_gone() -> None:
    name = "test-" + uuid.uuid4().hex[:8]
    first = subprocess.Popen([sys.executable, "-c", _HOLD, name], stdout=subprocess.PIPE)
    try:
        assert first.stdout is not None and first.stdout.readline() == b"held\n"

        with pytest.raises(AlreadyRunning, match=f"process {first.pid}"), only_one(name):
            pass
        # Another name, such as another port, is not in the way.
        with only_one(name + "-other"):
            pass

        # Killed outright, with no chance to tidy up: the lock is free at once.
        first.kill()
        first.wait()
        with only_one(name):
            # And while it is held here, it is held.
            second = subprocess.run([sys.executable, "-c", _HOLD, name], capture_output=True)
            assert second.returncode != 0 and b"AlreadyRunning" in second.stderr
    finally:
        first.kill()
        first.wait()
        for file in Path(tempfile.gettempdir()).glob(f"daimonion-{name}*.lock"):
            file.unlink()
