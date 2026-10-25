FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim

WORKDIR /app

# 1. Copy dependency and metadata files AND source code first
COPY pyproject.toml uv.lock README.md* ./
COPY src/ ./src/

# 2. Increase download timeout and install dependencies safely
ENV UV_HTTP_TIMEOUT=300
RUN uv sync --frozen --no-dev

# 3. Copy the rest of your project files
COPY . .

