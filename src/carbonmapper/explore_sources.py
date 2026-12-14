import json
from collections import Counter
from pathlib import Path

from carbonmapper.extract import get_sources
from carbonmapper.landing import RAW_DIR, write_jsonl

CAMPOS_NEGOCIO = (
    "sector", "plume_count", "emission_auto", "emission_uncertainty_auto",
    "persistence", "detection_date_count", "observation_date_count",
)


def leer_snapshot(path: Path) -> dict[str, dict]:
    """Lee un snapshot y lo indexa por source_name."""
    with path.open(encoding="utf-8") as f:
        propiedades = (json.loads(linea)["properties"] for linea in f)
        return {p["source_name"]: p for p in propiedades}


# 1) Descargar y guardar el snapshot de hoy
features = get_sources()
path = write_jsonl(features, "sources")
hoy = leer_snapshot(path)

print(f"Snapshot guardado en {path}: {len(features)} fuentes")
if len(hoy) != len(features):
    print(f"⚠ Hay source_name repetidos: {len(features) - len(hoy)} duplicados")
print("Por gas:  ", dict(Counter(p["gas"] for p in hoy.values())))
print("Cuencas:  ", Counter(p["basin_name"] for p in hoy.values()).most_common(15))

# 2) Comparar con el snapshot anterior, si existe
snapshots = sorted((RAW_DIR / "sources").glob("dt=*/sources.jsonl"))
if len(snapshots) < 2:
    print("\nEs el primer snapshot. Volvé a correr el script mañana para comparar.")
else:
    ayer = leer_snapshot(snapshots[-2])
    nuevas = hoy.keys() - ayer.keys()
    desaparecidas = ayer.keys() - hoy.keys()
    cambiadas = [
        n for n in hoy.keys() & ayer.keys()
        if any(hoy[n].get(c) != ayer[n].get(c) for c in CAMPOS_NEGOCIO)
    ]

    # ¿Las fuentes "desaparecidas" son en realidad renombres?
    pluma_a_fuente_hoy = {pid: n for n, p in hoy.items() for pid in p["plume_ids"]}
    renombradas = [
        n for n in desaparecidas
        if any(pid in pluma_a_fuente_hoy for pid in ayer[n]["plume_ids"])
    ]

    print(f"\nComparación {snapshots[-2].parent.name} → {snapshots[-1].parent.name}")
    print(f"  Fuentes nuevas:                     {len(nuevas)}")
    print(f"  Fuentes desaparecidas:              {len(desaparecidas)}")
    print(f"    de ellas, renombres (mismas plumas): {len(renombradas)}")
    print(f"  Fuentes con cambios de negocio:     {len(cambiadas)}")

    campos = Counter(
        c for n in cambiadas for c in CAMPOS_NEGOCIO if hoy[n].get(c) != ayer[n].get(c)
    )
    print("  Campos que más cambiaron:", campos.most_common())