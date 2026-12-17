"""Valida una clave estable para las fuentes: su primera detección (pluma ancla)."""
import json
import re
from datetime import datetime

from carbonmapper.landing import RAW_DIR

# plume_id = instrumento + fecha/hora de la escena: tan20261112t200353c48s4001-A, ang20160911t174834-C...
TIMESTAMP = re.compile(r"(\d{8}t\d{6})")
sin_fecha = set()


def momento(plume_id: str) -> datetime:
    match = TIMESTAMP.search(plume_id)
    if not match:
        sin_fecha.add(plume_id)
        return datetime.max
    return datetime.strptime(match.group(1), "%Y%m%dt%H%M%S")


def ancla(plume_ids: list[str]) -> str:
    """La pluma más antigua; ante empate de fecha, la menor alfabéticamente (determinístico)."""
    return min(plume_ids, key=lambda pid: (momento(pid), pid))


def leer(path) -> dict[str, str]:
    """source_name → pluma ancla."""
    with path.open(encoding="utf-8") as f:
        props = [json.loads(linea)["properties"] for linea in f]
    return {p["source_name"]: ancla(p["plume_ids"]) for p in props if p["plume_ids"]}


snapshots = sorted((RAW_DIR / "sources").glob("dt=*/sources.jsonl"))
ayer, hoy = leer(snapshots[-2]), leer(snapshots[-1])
anclas_ayer, anclas_hoy = set(ayer.values()), set(hoy.values())

print(f"Fuentes {snapshots[-2].parent.name}: {len(ayer):,} | anclas distintas: {len(anclas_ayer):,}")
print(f"Fuentes {snapshots[-1].parent.name}: {len(hoy):,} | anclas distintas: {len(anclas_hoy):,}")
print(f"plume_ids sin fecha reconocible: {len(sin_fecha)}\n")

mismo_nombre = ayer.keys() & hoy.keys()
renombradas = [n for n in hoy.keys() - ayer.keys() if hoy[n] in anclas_ayer]
ancla_cambiada = [n for n in mismo_nombre if ayer[n] != hoy[n]]

print(f"Continúan por NOMBRE:  {len(mismo_nombre):,}")
print(f"Continúan por ANCLA:   {len(anclas_ayer & anclas_hoy):,}")
print(f"  renombradas que el ancla recupera:  {len(renombradas):,}")
print(f"  mismo nombre pero ancla distinta:   {len(ancla_cambiada):,}")
print(f"Altas reales (ancla nunca vista):     {len(anclas_hoy - anclas_ayer):,}")
print(f"Bajas reales (ancla que desapareció): {len(anclas_ayer - anclas_hoy):,}")
print("Ejemplos sin fecha:", sorted(sin_fecha)[:5])