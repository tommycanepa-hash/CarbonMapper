import os
from pathlib import Path

# En mi máquina: "data" (relativo). En Docker: /app/data (lo define el Dockerfile).
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))