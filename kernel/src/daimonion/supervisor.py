"""The supervisor: the main process of a running kernel.

Written from spec/queue.hhhop.

It does no work itself. It starts the faces process and the worker process,
starts one again when it ends by itself, and stops them when it is told to
stop. It opens no database and serves nothing, so nothing a face or a job does
can bring it down.
"""

import asyncio
import logging
import os
import signal
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import FrameType

logger = logging.getLogger(__name__)

# How long a child that was told to stop is waited for before it is killed.
KILL_SECONDS = 30.0
# The wait before a child is started again: doubled, up to the limit, while it
# keeps ending within _SETTLED seconds of starting.
_FIRST_WAIT = 1.0
_LONGEST_WAIT = 30.0
_SETTLED = 60.0
# How a child knows who started it.
SUPERVISOR_VARIABLE = "DAIMONION_SUPERVISOR_PID"


@dataclass
class _Child:
    name: str
    command: Sequence[str]
    process: subprocess.Popen[bytes] | None = None
    started: float = 0.0
    wait: float = _FIRST_WAIT
    # When it may be started: at once the first time, after a wait later.
    due: float = 0.0


class Supervisor:
    def __init__(
        self, commands: Mapping[str, Sequence[str]], *, kill_seconds: float = KILL_SECONDS
    ) -> None:
        self._children = [_Child(name, command) for name, command in commands.items()]
        self._kill_seconds = kill_seconds

    def run(self) -> int:
        """Keep the children running until SIGTERM or SIGINT, then stop them all."""
        stop = threading.Event()

        def asked_to_stop(number: int, frame: FrameType | None) -> None:
            stop.set()

        for wanted in (signal.SIGTERM, signal.SIGINT):
            signal.signal(wanted, asked_to_stop)

        try:
            # Returns True once stop is set, and False after the short wait.
            while not stop.wait(0.2):
                for child in self._children:
                    self._look_after(child)
        finally:
            self._stop_all()
        return 0

    def _look_after(self, child: _Child) -> None:
        now = time.monotonic()
        if child.process is None:
            if now >= child.due:
                # The child inherits this process's environment, and learns who
                # its parent is, so that it can stop if the parent disappears.
                environment = {**os.environ, SUPERVISOR_VARIABLE: str(os.getpid())}
                child.process = subprocess.Popen(child.command, env=environment)  # noqa: S603
                child.started = now
                logger.info("started %s (pid %s)", child.name, child.process.pid)
            return
        code = child.process.poll()
        if code is None:
            return
        # It ended by itself. One that ran for a while starts again quickly;
        # one that keeps ending at once is given longer each time.
        if now - child.started >= _SETTLED:
            child.wait = _FIRST_WAIT
        logger.error(
            "%s ended with code %s; starting it again in %.0f s", child.name, code, child.wait
        )
        child.process = None
        child.due = now + child.wait
        child.wait = min(child.wait * 2, _LONGEST_WAIT)

    def _stop_all(self) -> None:
        running = [child for child in self._children if child.process is not None]
        for child in running:
            assert child.process is not None
            child.process.terminate()
        deadline = time.monotonic() + self._kill_seconds
        for child in running:
            assert child.process is not None
            try:
                child.process.wait(timeout=max(deadline - time.monotonic(), 0))
                logger.info("%s stopped", child.name)
            except subprocess.TimeoutExpired:
                logger.error("%s did not stop in time and is killed", child.name)
                child.process.kill()
                child.process.wait()


async def parent_gone() -> None:
    """Return once the supervisor that started this process is no longer its parent.

    A process whose parent dies is handed to another parent, which is how it
    can tell. A process started by hand has no supervisor, and this never
    returns.
    """
    given = os.environ.get(SUPERVISOR_VARIABLE, "")
    if not given.isdigit():
        await asyncio.Event().wait()
    while os.getppid() == int(given):
        await asyncio.sleep(1)
    logger.error("the supervisor is gone; stopping")
