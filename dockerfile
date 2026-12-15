# Imagen base: Python oficial slim, con la misma versión que .python-version
FROM python:3.11-slim

# Copio el binario de uv desde su imagen oficial (misma versión que uso localmente)
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv

# Usar el Python de la imagen; si la versión no coincide, fallar en vez de descargar otra
ENV UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# 1) Dependencias primero: cambian poco → Docker cachea esta capa
COPY pyproject.toml uv.lock .python-version README.md ./
RUN uv sync --frozen --no-dev --no-install-project

# 2) El código después: cambia seguido → solo se reconstruye desde acá
COPY src/ ./src/
RUN uv sync --frozen --no-dev

# Configuración por defecto (sin secretos)
ENV PATH="/app/.venv/bin:$PATH" \
    DATA_DIR=/app/data

CMD ["python", "-m", "carbonmapper.extract_plumes"]