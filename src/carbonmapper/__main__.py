import json

import requests

from carbonmapper.extract import BASE_URL, GASES, get_plumes, get_token

# 1) Distribución de plumas por estado
ESTADOS = ("published", "publish_ready", "publish_delayed", "valid", "hidden", "deleted")

for gas in GASES:
    print(f"\n{gas} por estado:")
    for estado in ESTADOS:
        r = get_plumes(gas=gas, limit=1, status=estado)
        print(f"  {estado:<16}{r['total_count']}")

# 2) Endpoint de fuentes
headers = {"Authorization": f"Bearer {get_token()}"}
r = requests.get(f"{BASE_URL}/catalog/sources.geojson", headers=headers, timeout=120)
r.raise_for_status()
features = r.json()["features"]

print(f"\nFuentes en el catálogo: {len(features)}")
print("Ejemplo de propiedades de una fuente:")
print(json.dumps(features[0]["properties"], indent=2, ensure_ascii=False))