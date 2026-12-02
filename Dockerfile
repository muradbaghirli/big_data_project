# Benchmark runner image: Python + uv + Java 17, linux/arm64 or amd64.
# All three engines (DataFusion, Spark, Spark+Comet) run in this one image so they share the
# same OS, kernel, filesystem and memory limit. Comet only ships Linux native libraries.

# ---- builder: resolve and install Python dependencies with uv ---------------------------
FROM python:3.12-slim-bookworm AS builder
COPY --from=ghcr.io/astral-sh/uv:0.11.6 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /build

# Dependencies first so this layer is cached until pyproject.toml / uv.lock change.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

# ---- runtime -----------------------------------------------------------------------------
FROM python:3.12-slim-bookworm AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

RUN groupadd --gid 1000 bench && useradd --uid 1000 --gid bench --create-home bench \
    && mkdir -p /spill && chown bench:bench /spill

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH" \
    JAVA_HOME=/opt/java \
    DFBENCH_SPILL_DIR=/spill \
    PYTHONUNBUFFERED=1

USER bench
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import dfbench, datafusion, pyspark" || exit 1
ENTRYPOINT ["dfbench"]
CMD ["--help"]
