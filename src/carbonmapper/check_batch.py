"""¿Qué pasó el 16/12? Distribución de las plumas modificadas ese día."""
from carbonmapper.load import get_connection, table_name

conn = get_connection()
cursor = conn.cursor()

consultas = {
    "Por versión de emisión": "p.payload.emission_version::varchar",
    "Por mes de publicación": "left(p.payload.published_at::varchar, 7)",
    "Por gas": "p.payload.gas::varchar",
}
for titulo, expresion in consultas.items():
    cursor.execute(
        f"select {expresion} as valor, count(*) from {table_name('plumes')} p "
        f"where p.source_file like 'plumes/dt=2026-12-16/%%incremental%%' "
        f"group by 1 order by 2 desc limit 10"
    )
    print(f"\n{titulo}:")
    for valor, n in cursor.fetchall():
        print(f"  {valor}: {n:,}")
conn.close()