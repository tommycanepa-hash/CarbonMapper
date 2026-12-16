"""Mide el tamaño de los registros raw, para validar el límite de VARCHAR de json_parse."""
import json

from carbonmapper.landing import RAW_DIR

URL_FIELDS = ("plume_png", "plume_rgb_png", "plume_tif", "con_tif", "rgb_png")
LIMITE = 65_535

for entity in ("plumes", "sources"):
    sizes = []
    for path in (RAW_DIR / entity).glob("dt=*/*.jsonl"):
        with path.open(encoding="utf-8") as f:
            for line in f:
                record = json.loads(line)
                if entity == "plumes":
                    for campo in URL_FIELDS:
                        record.pop(campo, None)
                sizes.append(len(json.dumps(record, ensure_ascii=False).encode("utf-8")))
    sizes.sort()
    print(
        f"{entity}: {len(sizes)} registros | mediana {sizes[len(sizes) // 2]:,} bytes | "
        f"máximo {sizes[-1]:,} bytes | por encima del límite: {sum(s > LIMITE for s in sizes)}"
    )