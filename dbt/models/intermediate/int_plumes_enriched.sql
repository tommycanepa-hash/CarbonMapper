-- Cada pluma con su grupo de sector y la cuenca de su fuente (según el último snapshot).
-- Las plumas no traen cuenca: la heredan de la fuente a la que pertenecen.

with latest_bridge as (

    select source_name, plume_name
    from {{ ref('stg_source_plumes') }}
    where snapshot_date = (select max(snapshot_date) from {{ ref('stg_source_plumes') }})

)

select
    p.plume_uuid,
    p.plume_name,
    s.source_anchor,
    coalesce(s.basin_name, 'Sin fuente asignada') as basin_name,
    p.gas,
    p.sector_code,
    coalesce(sc.sector_group, 'unattributed')     as sector_group,
    p.instrument,
    p.scene_at,
    date_trunc('month', p.scene_at)::date          as scene_month,
    p.emission_version,
    p.emission_rate_kg_h,
    p.emission_uncertainty_kg_h,
    (p.emission_rate_kg_h is not null and not coalesce(p.hide_emission, false)) as is_quantified

from {{ ref('stg_plumes') }} as p
left join latest_bridge as b
    on b.plume_name = p.plume_name
left join {{ ref('int_sources_current') }} as s
    on s.source_name = b.source_name
left join {{ ref('sector_codes') }} as sc
    on sc.sector_code = p.sector_code