FROM python:3.12-slim

# Java 17 required by Spark 4.x
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    # pdfplumber/pdfminer dependencies
    libpoppler-dev \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:$PATH"

# uv for fast dependency resolution
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app

COPY pyproject.toml uv.lock* ./
RUN uv sync --frozen --no-dev

COPY . .
RUN uv sync --frozen --no-dev

ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1

# Default: run the full offline pipeline from committed samples
CMD ["uv", "run", "make", "all"]
