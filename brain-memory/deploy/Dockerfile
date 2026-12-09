# Build from the repository root (needs brain-fabric and brain-data next to brain-memory):
#   docker build -f brain-memory/deploy/Dockerfile -t remnexa .
FROM python:3.14-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/remnexa
WORKDIR /src/brain-memory
COPY brain-fabric /src/brain-fabric
COPY brain-data /src/brain-data
COPY brain-memory/pyproject.toml brain-memory/uv.lock brain-memory/README.md ./
COPY brain-memory/src ./src
RUN uv sync --frozen --no-dev --no-editable --extra server

FROM python:3.14-slim
RUN useradd --system --uid 10001 --home-dir /data remnexa \
    && mkdir -p /data && chown remnexa /data
COPY --from=build /opt/remnexa /opt/remnexa
COPY brain-memory/deploy/bootstrap.sh brain-memory/deploy/loopback_forward.py /opt/deploy/
ENV PATH=/opt/remnexa/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER remnexa
EXPOSE 8811
ENTRYPOINT ["remnexa"]
CMD ["serve", "--directory", "/data/remnexa", "--host", "0.0.0.0", "--public"]
