-- Una fila por pluma, en su estado más reciente.
-- Desarma el JSON (SUPER) en columnas tipadas y elimina los duplicados de la capa raw.

with plumes as (

    select
        p.payload.id::varchar                          as plume_uuid,
        p.payload.plume_id::varchar                    as plume_name,
        p.payload.gas::varchar                         as gas,
        nullif(nullif(p.payload.sector::varchar, 'NA'), 'NULL') as sector_code,
        p.payload.instrument::varchar                  as instrument,
        p.payload.platform::varchar                    as platform,
        {{ iso_to_timestamp('p.payload.scene_timestamp') }} as scene_at,
        {{ iso_to_timestamp('p.payload.published_at') }}    as published_at,
        {{ iso_to_timestamp('p.payload.modified') }}        as modified_at,
        p.payload.emission_auto::float8                as emission_rate_kg_h,
        p.payload.emission_uncertainty_auto::float8    as emission_uncertainty_kg_h,
        p.payload.emission_version::varchar            as emission_version,
        p.payload.processing_software::varchar         as processing_software,
        p.payload.plume_quality::varchar               as plume_quality,
        p.payload.hide_emission::boolean               as hide_emission,
        p.payload.is_offshore::boolean                 as is_offshore,
        p.payload.wind_speed_avg_auto::float8          as wind_speed_m_s,
        p.payload.geometry_json.coordinates[0]::float8 as longitude,
        p.payload.geometry_json.coordinates[1]::float8 as latitude,
        p.loaded_at

    from {{ source('carbonmapper', 'raw_plumes') }} as p

),

ranked as (

    select
        *,
        row_number() over (
            partition by plume_uuid
            order by modified_at desc, loaded_at desc
        ) as row_num

    from plumes

)

select
    plume_uuid,
    plume_name,
    gas,
    sector_code,
    instrument,
    platform,
    scene_at,
    published_at,
    modified_at,
    emission_rate_kg_h,
    emission_uncertainty_kg_h,
    emission_version,
    processing_software,
    plume_quality,
    hide_emission,
    is_offshore,
    wind_speed_m_s,
    longitude,
    latitude

from ranked
where row_num = 1