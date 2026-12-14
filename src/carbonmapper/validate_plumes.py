import json

from carbonmapper.extract import GASES
from carbonmapper.landing import RAW_DIR


def leer_ids(path) -> set[str]:
    with path.open(encoding="utf-8") as f:
        return {json.loads(linea)["id"] for linea in f}


for gas in GASES:
    archivos = sorted((RAW_DIR / "plumes").glob(f"dt=*/plumes_{gas}_*.jsonl"))
    print(f"\n{gas}")
    vistos: set[str] = set()
    for path in archivos:
        ids = leer_ids(path)
        repetidos = ids & vistos
        print(f"  {path.name}: {len(ids)} plumas | ya vistas antes: {len(repetidos)} | nuevas: {len(ids - vistos)}")
        vistos |= ids
    print(f"  Total de plumas distintas en raw: {len(vistos)}")