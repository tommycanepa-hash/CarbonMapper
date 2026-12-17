-- Una fila por fuente por snapshot diario, con el JSON desarmado en columnas tipadas.

select
    s.payload.properties.source_name::varchar || '|' || s.partition_date::varchar as source_snapshot_id,
    s.partition_date                                       as snapshot_date,
    s.payload.properties.source_name::varchar              as source_name,
    s.payload.properties.gas::varchar                      as gas,
    nullif(nullif(s.payload.properties.sector::varchar, 'NA'), 'NULL') as sector_code,
    s.payload.properties.basin_name::varchar               as basin_name,
    s.payload.properties.country_iso::varchar              as country_iso,
    s.payload.properties.plume_count::int                  as plume_count,
    s.payload.properties.emission_auto::float8             as emission_rate_kg_h,
    s.payload.properties.emission_uncertainty_auto::float8 as emission_uncertainty_kg_h,
    s.payload.properties.persistence::float8               as persistence,
    s.payload.properties.detection_date_count::int         as detection_days,
    s.payload.properties.observation_date_count::int       as observation_days,
    s.payload.properties.timestamp_min::varchar::date      as first_detection_date,
    s.payload.properties.timestamp_max::varchar::date      as last_detection_date

from {{ source('carbonmapper', 'raw_sources') }} as s