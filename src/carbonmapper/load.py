"""Carga idempotente de los JSON Lines crudos en Redshift (capa raw).

Por cada archivo: DELETE de sus filas + INSERT por lotes, en una sola transacción.
Cargar el mismo archivo 1 o 10 veces deja la tabla igual.
"""
import argparse
import json
import os
import re
from collections.abc import Iterator
from pathlib import Path

import redshift_connector
from dotenv import load_dotenv

from carbonmapper.landing import RAW_DIR

load_dotenv()

# URLs firmadas: vencen en ~1 h y cambian en cada llamada. Quedan en los archivos locales, no en el warehouse.
EXCLUDED_PLUME_FIELDS = ("plume_png", "plume_rgb_png", "plume_tif", "con_tif", "rgb_png")
BATCH_ROWS = 500
MAX_RECORD_BYTES = 65_535  # límite del VARCHAR que recibe json_parse

DDL = """
create table if not exists {table} (
    source_file    varchar(256) not null,
    partition_date date         not null,
    load_type      varchar(16)  not null,
    payload        super        not null,
    loaded_at      timestamp    default getdate()
)
sortkey (partition_date)
"""


def quote(identifier: str) -> str:
    """Entrecomilla un identificador (el schema empieza con un dígito)."""
    return f'"{identifier}"'


def table_name(entity: str, schema: str | None = None) -> str:
    schema = schema or os.environ["REDSHIFT_SCHEMA"]
    return f"{quote(schema)}.raw_{entity}"


def get_connection(params: dict | None = None) -> redshift_connector.Connection:
    """Conexión con parámetros explícitos (Airflow) o desde variables de entorno (local)."""
    params = params or {
        "host": os.environ["REDSHIFT_HOST"],
        "port": int(os.environ.get("REDSHIFT_PORT", "5439")),
        "database": os.environ["REDSHIFT_DB"],
        "user": os.environ["REDSHIFT_USER"],
        "password": os.environ["REDSHIFT_PASSWORD"],
    }
    return redshift_connector.connect(**params, timeout=30)


def ensure_tables(cursor, schema: str | None = None) -> None:
    for entity in ("plumes", "sources"):
        cursor.execute(DDL.format(table=table_name(entity, schema)))


def file_metadata(path: Path) -> dict:
    """Metadatos de control a partir de la ruta del archivo."""
    relative = path.resolve().relative_to(RAW_DIR.resolve()).as_posix()
    entity = relative.split("/")[0]
    if entity not in ("plumes", "sources"):
        raise ValueError(f"Archivo fuera de data/raw/plumes o data/raw/sources: {relative}")
    partition = re.search(r"dt=(\d{4}-\d{2}-\d{2})", relative)
    if entity == "sources":
        load_type = "snapshot"
    elif "_full" in path.name:
        load_type = "full"
    else:
        load_type = "incremental"
    return {
        "source_file": relative,
        "entity": entity,
        "partition_date": partition.group(1),
        "load_type": load_type,
    }


def iter_payloads(path: Path, entity: str) -> Iterator[str]:
    """Lee el archivo línea por línea y devuelve cada registro como texto JSON listo para json_parse."""
    with path.open(encoding="utf-8") as f:
        for line_number, line in enumerate(f, start=1):
            record = json.loads(line)
            if entity == "plumes":
                for field in EXCLUDED_PLUME_FIELDS:
                    record.pop(field, None)
            text = json.dumps(record, ensure_ascii=False)
            size = len(text.encode("utf-8"))
            if size > MAX_RECORD_BYTES:
                raise ValueError(f"{path.name}, línea {line_number}: {size:,} bytes supera el límite de VARCHAR")
            yield text


def _insert_batch(cursor, table: str, meta: dict, batch: list[str]) -> None:
    placeholders = ", ".join(["(%s, %s, %s, json_parse(%s))"] * len(batch))
    params = []
    for payload in batch:
        params += [meta["source_file"], meta["partition_date"], meta["load_type"], payload]
    cursor.execute(
        f"insert into {table} (source_file, partition_date, load_type, payload) values {placeholders}",
        params,
    )


def load_file(path: str | Path, schema: str | None = None, conn_params: dict | None = None) -> dict:
    """Carga un archivo raw de forma idempotente: DELETE + INSERT en una transacción."""
    path = Path(path)
    meta = file_metadata(path)
    table = table_name(meta["entity"], schema)

    conn = get_connection(conn_params)
    try:
        cursor = conn.cursor()
        ensure_tables(cursor, schema)
        cursor.execute(f"delete from {table} where source_file = %s", (meta["source_file"],))

        rows, batch = 0, []
        for payload in iter_payloads(path, meta["entity"]):
            batch.append(payload)
            if len(batch) == BATCH_ROWS:
                _insert_batch(cursor, table, meta, batch)
                rows += len(batch)
                batch = []
        if batch:
            _insert_batch(cursor, table, meta, batch)
            rows += len(batch)

        conn.commit()  # recién acá se hace visible: o el archivo completo, o nada
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {"source_file": meta["source_file"], "rows": rows}


def main() -> None:
    parser = argparse.ArgumentParser(description="Carga archivos raw en Redshift.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--file", help="Ruta de un archivo .jsonl dentro de data/raw.")
    group.add_argument("--all", action="store_true", help="Carga todos los archivos de data/raw.")
    args = parser.parse_args()

    paths = sorted(RAW_DIR.glob("*/dt=*/*.jsonl")) if args.all else [Path(args.file)]
    for path in paths:
        result = load_file(path)
        print(f"{result['rows']:>7,} filas → {result['source_file']}")


if __name__ == "__main__":
    main()