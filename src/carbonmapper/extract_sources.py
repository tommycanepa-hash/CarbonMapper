"""Snapshot del catálogo de fuentes. Refleja el estado ACTUAL de la API: no es backfilleable."""
import argparse
from datetime import date

from carbonmapper.extract import get_sources
from carbonmapper.landing import write_jsonl


def extract_sources_snapshot(run_date: date, token: str | None = None) -> dict:
    features = get_sources(token=token)
    path = write_jsonl(features, entity="sources", run_date=run_date)
    return {"path": str(path), "count": len(features)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Snapshot de fuentes de Carbon Mapper.")
    parser.add_argument("--date", required=True, help="Día UTC al que se asigna el snapshot (YYYY-MM-DD).")
    args = parser.parse_args()
    r = extract_sources_snapshot(date.fromisoformat(args.date))
    print(f"{r['count']} fuentes → {r['path']}")


if __name__ == "__main__":
    main()