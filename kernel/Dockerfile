# The kernel's image. compose.yaml runs it twice: once for set-up, once to serve.

FROM ghcr.io/astral-sh/uv:python3.14-bookworm-slim

WORKDIR /app
# Compiled ahead, so a start does not wait for it; copied, since the cache is on
# another file system.
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy

# The dependencies first, in a layer of their own: they change far less often
# than the code, so most builds reuse it.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

RUN useradd --system daimonion
USER daimonion

ENV PATH="/app/.venv/bin:$PATH"
ENTRYPOINT ["daimonion"]
# Inside the container both sides listen on every address; compose.yaml is what
# publishes each port, and it offers the owner side to the server itself only.
CMD ["serve", "--host", "0.0.0.0", "--owner-host", "0.0.0.0"]
