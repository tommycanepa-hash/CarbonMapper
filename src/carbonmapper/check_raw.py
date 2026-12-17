"""Muestra cuántas filas hay en cada tabla raw, por archivo de origen."""
from carbonmapper.load import ensure_tables, get_connection, table_name

conn = get_connection()
cursor = conn.cursor()
ensure_tables(cursor)
conn.commit()

for entity in ("plumes", "sources"):
    cursor.execute(
        f"select load_type, count(distinct source_file), count(*) "
        f"from {table_name(entity)} group by 1 order by 1"
    )
    for load_type, files, rows in cursor.fetchall():
        print(f"raw_{entity:<8} {load_type:<12} {files:>3} archivos {rows:>9,} filas")

# Una muestra: así se lee un campo dentro del SUPER
cursor.execute(
    f"select p.payload.plume_id, p.payload.gas, p.payload.emission_auto "
    f"from {table_name('plumes')} p limit 3"
)
for row in cursor.fetchall():
    print(row)
conn.close()