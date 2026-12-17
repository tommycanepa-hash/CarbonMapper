-- Una fila por (snapshot, fuente, pluma): desarma la lista plume_ids de cada fuente.

select
    s.partition_date                          as snapshot_date,
    s.payload.properties.source_name::varchar as source_name,
    pid::varchar                              as plume_name

from {{ source('carbonmapper', 'raw_sources') }} as s,
     s.payload.properties.plume_ids as pid