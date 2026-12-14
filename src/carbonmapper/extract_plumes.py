from datetime import datetime, timedelta, timezone

from carbonmapper.extract import GASES, iter_plumes
from carbonmapper.landing import write_jsonl
from carbonmapper.state import load_watermark, save_watermark

import argparse

LOOKBACK = timedelta(hours=6)


def to_dt(texto: str) -> datetime:
    return datetime.fromisoformat(texto.replace("Z", "+00:00"))


def extract_gas(gas: str, run_ts: datetime, full: bool = False) -> None:
    key = f"plumes_{gas}"
    watermark = None if full else load_watermark(key)

    filtros = {}
    if watermark is None:
        modo = "full refresh (reconciliación)" if full else "carga completa (backfill)"
        print(f"[{gas}] {modo}")
    else:
        desde = (watermark - LOOKBACK).strftime("%Y-%m-%dT%H:%M:%SZ")
        filtros["modified_at"] = f"{desde}/.."
        print(f"[{gas}] Incremental desde {desde}")

    stats = {"count": 0, "max_modified": None}

    def enriquecer(plumas):
        """Agrega metadata de carga y calcula el nuevo watermark mientras las plumas pasan."""
        for p in plumas:
            p["_extracted_at"] = run_ts.isoformat()
            modified = to_dt(p["modified"])
            if stats["max_modified"] is None or modified > stats["max_modified"]:
                stats["max_modified"] = modified
            stats["count"] += 1
            yield p

    path = write_jsonl(
        enriquecer(iter_plumes(gas, **filtros)),
        entity="plumes",
                name=f"plumes_{gas}_{'full_' if full or watermark is None else ''}{run_ts:%Y%m%dT%H%M%SZ}",
        run_date=run_ts.date(),
    )
    print(f"[{gas}] {stats['count']} plumas → {path}")

    # El watermark avanza SOLO después de que el archivo quedó escrito
    if stats["max_modified"]:
        save_watermark(key, stats["max_modified"])
        print(f"[{gas}] Nuevo watermark: {stats['max_modified'].isoformat()}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Extrae plumas de Carbon Mapper.")
    parser.add_argument("--full", action="store_true", help="Ignora el watermark y trae el catálogo completo.")
    args = parser.parse_args()

    run_ts = datetime.now(timezone.utc).replace(microsecond=0)
    for gas in GASES:
        extract_gas(gas, run_ts, full=args.full)


if __name__ == "__main__":
    main()