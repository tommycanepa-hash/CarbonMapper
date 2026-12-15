import json
from datetime import datetime
from pathlib import Path
from carbonmapper.config import DATA_DIR

STATE_FILE = DATA_DIR / "state" / "watermarks.json"


def _load_all() -> dict:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {}


def load_watermark(key: str) -> datetime | None:
    valor = _load_all().get(key)
    return datetime.fromisoformat(valor) if valor else None


def save_watermark(key: str, value: datetime) -> None:
    estado = _load_all()
    estado[key] = value.isoformat()
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(estado, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)