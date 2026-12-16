"""Extracción de plumas: por intervalo de tiempo (idempotente) o completa (reconciliación).

El nombre del archivo ya no lleva timestamp: plumes_CH4_incremental.jsonl dentro de dt=2026-12-14/. 
Mismo día, mismo archivo. Esa es la idempotencia, el equivalente a "borrar el día y volver a insertarlo".

--date es obligatorio: la CLI también procesa un día explícito y nunca adivina a partir de today(). Así se comporta igual que el DAG.

La escritura atómica de landing.py sigue funcionando: si una corrida falla a la mitad, el archivo anterior del mismo día queda intacto.

Las funciones devuelven {gas, path, count}: es exactamente lo que va a viajar por XCom"""
 
import argparse
from collections.abc import Iterable, Iterator
from datetime import date, datetime, time, timedelta, timezone

from carbonmapper.extract import GASES, iter_plumes
from carbonmapper.landing import write_jsonl

# Solapamiento al inicio del intervalo, por plumas que se hacen visibles con demora.
# Los duplicados que genera se eliminan en dbt.
LOOKBACK = timedelta(hours=2)
API_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _annotate(plumas: Iterable[dict], stats: dict) -> Iterator[dict]:
    """Agrega metadata de carga y cuenta registros mientras pasan (streaming)."""
    extracted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")  # cuándo se cargó, no qué se procesa
    for p in plumas:
        p["_extracted_at"] = extracted_at
        stats["count"] += 1
        yield p


def extract_plumes_window(gas: str, start: datetime, end: datetime, token: str | None = None) -> dict:
    """Extrae las plumas de `gas` modificadas en [start - LOOKBACK, end).

    El archivo de salida depende solo del intervalo: re-ejecutar sobrescribe, no duplica.
    """
    desde = (start - LOOKBACK).strftime(API_FMT)
    hasta = end.strftime(API_FMT)
    stats = {"count": 0}
    path = write_jsonl(
        _annotate(iter_plumes(gas, token=token, modified_at=f"{desde}/{hasta}"), stats),
        entity="plumes",
        name=f"plumes_{gas}_incremental",
        run_date=start.date(),
    )
    return {"gas": gas, "path": str(path), "count": stats["count"]}


def extract_plumes_full(gas: str, run_date: date, token: str | None = None) -> dict:
    """Foto completa del catálogo de `gas` (reconciliación). Un archivo por día."""
    stats = {"count": 0}
    path = write_jsonl(
        _annotate(iter_plumes(gas, token=token), stats),
        entity="plumes",
        name=f"plumes_{gas}_full",
        run_date=run_date,
    )
    return {"gas": gas, "path": str(path), "count": stats["count"]}


def main() -> None:
    parser = argparse.ArgumentParser(description="Extrae plumas de Carbon Mapper para un día UTC.")
    parser.add_argument("--date", required=True, help="Día UTC a procesar (YYYY-MM-DD).")
    parser.add_argument("--full", action="store_true", help="Foto completa del catálogo (reconciliación).")
    args = parser.parse_args()

    dia = date.fromisoformat(args.date)
    start = datetime.combine(dia, time.min, tzinfo=timezone.utc)

    for gas in GASES:
        if args.full:
            r = extract_plumes_full(gas, dia)
        else:
            r = extract_plumes_window(gas, start, start + timedelta(days=1))
        print(f"[{gas}] {r['count']} plumas → {r['path']}")


if __name__ == "__main__":
    main()