"""The kernel's two servers, the agent side and the owner side, end together."""

import signal
import socket
import subprocess
import sys
import time
import urllib.request

import pytest

_TWO_SERVERS = """
import asyncio, sys
import uvicorn
from daimonion.cli import serve_together

async def app(scope, receive, send):
    if scope["type"] != "http":
        return
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"here"})

servers = [
    uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=int(port), log_config=None))
    for port in sys.argv[1:]
]
asyncio.run(serve_together(*servers))
"""


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _answers(port: int) -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=1) as answer:
            return answer.read() == b"here"
    except OSError:
        return False


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT])
def test_one_signal_stops_both_servers(stop: signal.Signals) -> None:
    ports = [_free_port(), _free_port()]
    process = subprocess.Popen([sys.executable, "-c", _TWO_SERVERS, *map(str, ports)])
    try:
        deadline = time.monotonic() + 15
        while not all(_answers(port) for port in ports):
            assert time.monotonic() < deadline, "the two servers did not start"
            assert process.poll() is None
            time.sleep(0.05)

        process.send_signal(stop)
        process.wait(timeout=10)
        assert not any(_answers(port) for port in ports)
    finally:
        process.kill()
        process.wait()
