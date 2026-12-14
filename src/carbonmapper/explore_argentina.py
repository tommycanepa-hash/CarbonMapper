import json
from collections import Counter

from carbonmapper.landing import RAW_DIR

# Leemos el snapshot más reciente que ya está en disco (no llama a la API)
ultimo = sorted((RAW_DIR / "sources").glob("dt=*/sources.jsonl"))[-1]
with ultimo.open(encoding="utf-8") as f:
    fuentes = [json.loads(linea)["properties"] for linea in f]

arg = [p for p in fuentes if p.get("country_iso") == "ARG"]

print(f"Snapshot: {ultimo.parent.name}")
print(f"Fuentes en Argentina: {len(arg)} de {len(fuentes)}")
print(f"Plumas en esas fuentes: {sum(p['plume_count'] for p in arg)}")
print("Por cuenca:", Counter(p["basin_name"] for p in arg).most_common())
print("Por gas:   ", dict(Counter(p["gas"] for p in arg)))
print("Cuenca × sector:", Counter((p["basin_name"], p["sector"]) for p in arg).most_common())

# ¿Cómo llama Carbon Mapper a la cuenca neuquina, en cualquier país?
nombres = {p["basin_name"] for p in fuentes if p["basin_name"] and "neu" in p["basin_name"].lower()}
print("Cuencas con 'neu' en el nombre:", nombres)

# Verificaciones para la tabla puente pluma ↔ fuente
neuquen = [p for p in fuentes if p["basin_name"] == "Neuquen"]
todas = [pid for p in fuentes for pid in p["plume_ids"]]

print(f"\nPlumas en fuentes de la cuenca Neuquen:   {sum(p['plume_count'] for p in neuquen)}")
print(f"Plumas en fuentes (global, con repetidos): {len(todas)}")
print(f"Plumas únicas en fuentes (global):         {len(set(todas))}")