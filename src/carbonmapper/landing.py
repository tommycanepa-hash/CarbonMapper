import json
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from carbonmapper.config import DATA_DIR

RAW_DIR = DATA_DIR / "raw"


def write_jsonl(
    records: Iterable[dict],
    entity: str,
    name: str | None = None,
    run_date: date | None = None,
) -> Path:
    """Guarda registros crudos en JSON Lines, particionados por fecha, con escritura atómica."""
    run_date = run_date or date.today()
    path = RAW_DIR / entity / f"dt={run_date.isoformat()}" / f"{name or entity}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)

    tmp = path.with_suffix(".jsonl.tmp")
    with tmp.open("w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    tmp.replace(path)  # el archivo final aparece solo si todo salió bien
    return path