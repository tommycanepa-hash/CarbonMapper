from collections import Counter
from datetime import datetime

from carbonmapper.extract import GASES, get_plumes

# Orden: lon_oeste, lat_sur, lon_este, lat_norte
VACA_MUERTA_BBOX = [-70.5, -39.5, -68.0, -36.5]


def to_dt(texto: str) -> datetime:
    return datetime.fromisoformat(texto.replace("Z", "+00:00"))


def resumir(gas: str) -> None:
    data = get_plumes(gas=gas, limit=1000, bbox=VACA_MUERTA_BBOX, status="all")
    items = data["items"]

    print(f"\n{'=' * 60}")
    print(f" {gas}: {data['total_count']} plumas en Vaca Muerta (recibidas: {len(items)})")
    print("=" * 60)

    if not items:
        return
    if len(items) < data["total_count"]:
        print("  ⚠ Hay más plumas que las recibidas: va a hacer falta paginar.")

    for campo in ("status", "emission_version", "plume_quality", "sector", "instrument"):
        print(f"  {campo:<18}{dict(Counter(p.get(campo) for p in items))}")

    # ¿Cuántas se modificaron al menos 1 día después de publicarse?
    modificadas = [
        p for p in items
        if p.get("published_at")
        and (to_dt(p["modified"]) - to_dt(p["published_at"])).days >= 1
    ]
    print(f"\n  Modificadas >= 1 día después de publicarse: {len(modificadas)}")
    for p in modificadas[:5]:
        print(f"    {p['plume_id']}  publicada {p['published_at'][:10]}  modificada {p['modified'][:10]}")


for gas in GASES:
    resumir(gas)