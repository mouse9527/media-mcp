# media-mcp: home media pipeline MCP server (Streamable HTTP on :8080/mcp)
# Built by .github/workflows/image.yml (GitHub Actions, linux/amd64 -> ghcr.io/mouse9527/media-mcp, by digest).
# Change the base image source (e.g. a private registry proxy): --build-arg BASE=<registry>/library
ARG BASE=docker.io/library

FROM ${BASE}/python:3.13-slim-bookworm AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /src
COPY pyproject.toml ./
COPY src ./src
RUN python -m venv /opt/venv && /opt/venv/bin/pip install . && /opt/venv/bin/pip freeze > /opt/venv/requirements.lock

FROM ${BASE}/python:3.13-slim-bookworm
COPY --from=build /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp
# S0: the service runs as uid 1024 / gid 100 (owner of the NAS media directories)
USER 1024:100
EXPOSE 8080
LABEL org.opencontainers.image.source="https://github.com/mouse9527/media-mcp" \
      org.opencontainers.image.description="media-mcp: aria2 / OpenList / Jellyfin / NAS storage MCP server"
ENTRYPOINT ["media-mcp"]
