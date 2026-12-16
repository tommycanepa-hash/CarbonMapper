"""Compara los dos últimos snapshots de fuentes en disco, sin llamar a la API.

Objetivo: validar si source_name es una clave estable para la SCD2 de fuentes.
"""
import json
from collections import Counter

from carbonmapper.landing import RAW_DIR

CAMPOS_NEGOCIO = (
    "sector", "plume_count", "emission_auto", "emission_uncertainty_auto",
    "persistence", "detection_date_count", "observation_date_count",
)


def leer(path) -> dict[str, dict]:
    with path.open(encoding="utf-8") as f:
        props = (json.loads(linea)["properties"] for linea in f)
        return {p["source_name"]: p for p in props}


snapshots = sorted((RAW_DIR / "sources").glob("dt=*/sources.jsonl"))
ayer, hoy = leer(snapshots[-2]), leer(snapshots[-1])
print(f"{snapshots[-2].parent.name}: {len(ayer):,} fuentes → {snapshots[-1].parent.name}: {len(hoy):,} fuentes\n")

nuevas = hoy.keys() - ayer.keys()
desaparecidas = ayer.keys() - hoy.keys()
comunes = hoy.keys() & ayer.keys()

# ¿A qué fuente pertenecía cada pluma ayer?
pluma_a_fuente_ayer = {pid: n for n, p in ayer.items() for pid in p["plume_ids"]}

# Nuevas "puras": ninguna de sus plumas pertenecía ayer a otra fuente
nuevas_puras = [n for n in nuevas if not any(pid in pluma_a_fuente_ayer for pid in hoy[n]["plume_ids"])]
# Nuevas por reagrupamiento: al menos una pluma venía de otra fuente
nuevas_reagrupadas = [n for n in nuevas if n not in nuevas_puras]

cambiadas = [n for n in comunes if any(hoy[n].get(c) != ayer[n].get(c) for c in CAMPOS_NEGOCIO)]

print(f"Fuentes comunes (mismo source_name):        {len(comunes):,}")
print(f"  con cambios de negocio:                   {len(cambiadas):,}")
print(f"Fuentes nuevas:                             {len(nuevas):,}")
print(f"  nuevas puras (plumas nunca vistas):       {len(nuevas_puras):,}")
print(f"  nuevas por reagrupamiento:                {len(nuevas_reagrupadas):,}")
print(f"Fuentes desaparecidas:                      {len(desaparecidas):,}")

campos = Counter(c for n in cambiadas for c in CAMPOS_NEGOCIO if hoy[n].get(c) != ayer[n].get(c))
print("\nCampos que más cambiaron:", campos.most_common())

# Un ejemplo concreto de reagrupamiento, si lo hay
if nuevas_reagrupadas:
    n = nuevas_reagrupadas[0]
    origenes = Counter(pluma_a_fuente_ayer.get(pid, "(pluma nueva)") for pid in hoy[n]["plume_ids"])
    print(f"\nEjemplo: {n}")
    print(f"  sus plumas venían de: {dict(origenes)}")