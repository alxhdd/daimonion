"""The agent side: every way an outside agent reaches the running kernel, behind the token check.

Three things are served: the memory tools, at /mcp; the addresses the adapter's
hooks call, under /hooks; and /health. Everything but /health needs a machine's
token. The owner side is another application, on another port (owner.py).
"""

from mcp.server.mcpserver import MCPServer
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from daimonion.hooks import add_hooks
from daimonion.kernel import Kernel
from daimonion.store.database import StoreUnavailable
from daimonion.tokens import TokenCheck
from daimonion.tools import INSTRUCTIONS, add_tools


def create_app(kernel: Kernel, tokens: TokenCheck) -> ASGIApp:
    """The whole application, behind the token check."""
    server = MCPServer("daimonion", instructions=INSTRUCTIONS)
    add_tools(server, kernel)
    add_hooks(server, kernel)
    return RequireToken(server.streamable_http_app(), tokens)


class RequireToken:
    """Refuses a request without a valid token before any other code sees it."""

    def __init__(self, app: ASGIApp, tokens: TokenCheck) -> None:
        self._app = app
        self._tokens = tokens

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            # The server starting and stopping, not somebody calling.
            await self._app(scope, receive, send)
            return
        if scope["type"] != "http":
            return
        if scope["path"] == "/health":
            await JSONResponse({"status": "ok"})(scope, receive, send)
            return

        scheme, _, token = Headers(scope=scope).get("authorization", "").partition(" ")
        try:
            machine = (
                await self._tokens.machine_for(token.strip())
                if scheme.lower() == "bearer"
                else None
            )
        except StoreUnavailable:
            refusal = JSONResponse({"error": "the token cannot be checked right now"}, 503)
            await refusal(scope, receive, send)
            return
        if machine is None:
            refusal = JSONResponse(
                {"error": "a valid machine token is required"},
                401,
                headers={"WWW-Authenticate": "Bearer"},
            )
            await refusal(scope, receive, send)
            return

        scope.setdefault("state", {})["machine"] = machine
        await self._app(scope, receive, send)
