-- Asigna a cada fuente su clave estable (pluma ancla = primera detección) y su grupo de sector.
-- El source_name de Carbon Mapper cambia cuando se mueve el centro del grupo de plumas.

with ranked_plumes as (

    select
        snapshot_date,
        source_name,
        plume_name,
        -- AAAAMMDDtHHMMSS ordena cronológicamente como texto; se busca en cualquier posición (caso av3)
        row_number() over (
            partition by snapshot_date, source_name
            order by regexp_substr(plume_name, '[0-9]{8}t[0-9]{6}'), plume_name
        ) as row_num

    from {{ ref('stg_source_plumes') }}

),

anchors as (

    select snapshot_date, source_name, plume_name as source_anchor
    from ranked_plumes
    where row_num = 1

)

select
    a.source_anchor || '|' || s.snapshot_date::varchar as source_snapshot_key,
    a.source_anchor,
    s.snapshot_date,
    s.source_name,
    s.gas,
    s.sector_code,
    coalesce(sc.sector_group, 'unattributed') as sector_group,
    coalesce(s.basin_name, 'Sin cuenca')      as basin_name,
    s.country_iso,
    s.plume_count,
    s.emission_rate_kg_h,
    s.emission_uncertainty_kg_h,
    s.persistence,
    s.detection_days,
    s.observation_days,
    s.first_detection_date,
    s.last_detection_date

from {{ ref('stg_sources') }} as s
join anchors as a
    on  a.snapshot_date = s.snapshot_date
    and a.source_name   = s.source_name
left join {{ ref('sector_codes') }} as sc
    on sc.sector_code = s.sector_code