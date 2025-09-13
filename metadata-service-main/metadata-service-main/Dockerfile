FROM python:3.11

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1
# Tạo thư mục làm việc
WORKDIR /app

# Cài đặt dependencies trước (tốt cho cache)
COPY pyproject.toml .
COPY uv.lock .

RUN uv sync --locked --no-dev

# Copy source code
COPY src .

ENV PATH="/app/.venv/bin:$PATH"
# Command mặc định để khởi động FastAPI bằng Uvicorn
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
