"""¿Las plumas del 16/12 son nuevas o reprocesadas? Cruce con la reconciliación del 14/12."""
from carbonmapper.load import get_connection, table_name

t = table_name("plumes")
conn = get_connection()
cursor = conn.cursor()

# 1) Transiciones de versión: ¿cuántas plumas ya existían y con qué versión?
cursor.execute(f"""
    with nuevo as (
        select p.payload.id::varchar               as id,
               p.payload.emission_version::varchar as version_nueva,
               p.payload.emission_auto::float8     as emision_nueva
        from {t} p
        where p.source_file like 'plumes/dt=2026-12-16/%%incremental%%'
    ),
    anterior as (
        select distinct
               p.payload.id::varchar               as id,
               p.payload.emission_version::varchar as version_anterior,
               p.payload.emission_auto::float8     as emision_anterior
        from {t} p
        where p.load_type = 'full' and p.partition_date = '2026-12-14'
    )
    select a.version_anterior,
           n.version_nueva,
           count(*)  as plumas,
           avg(case when a.emision_anterior > 0
                    then (n.emision_nueva - a.emision_anterior) / a.emision_anterior end) as cambio_relativo
    from nuevo n
    left join anterior a on a.id = n.id
    group by 1, 2
    order by 3 desc
""")
print("Versión el 14/12 → versión el 16/12 | plumas | cambio relativo promedio de la emisión")
for anterior, nueva, plumas, cambio in cursor.fetchall():
    anterior = anterior or "(no existía)"
    cambio_txt = f"{cambio:+.1%}" if cambio is not None else "—"
    print(f"  {anterior:>12} → {nueva or '—':<5} | {plumas:>5,} | {cambio_txt}")

# 2) ¿De cuándo son las escenas (las observaciones del satélite)?
cursor.execute(f"""
    select left(p.payload.scene_timestamp::varchar, 4) as anio, count(*)
    from {t} p
    where p.source_file like 'plumes/dt=2026-12-16/%%incremental%%'
    group by 1 order by 1
""")
print("\nAño de la escena observada:")
for anio, n in cursor.fetchall():
    print(f"  {anio}: {n:,}")
conn.close()