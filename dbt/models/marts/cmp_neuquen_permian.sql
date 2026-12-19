-- P2 y P3: comparación de cuencas sobre FUENTES (tasas medias en el tiempo, que sí se suman).
-- Las cuencas salen de la variable basins_to_compare (dbt_project.yml).

{% set cuencas = var('basins_to_compare') %}

select
    basin_name,
    gas,
    sector_group,
    count(*)                 as active_sources,
    sum(plume_count)         as plumes,
    sum(emission_rate_kg_h)  as total_emission_rate_kg_h,
    sum(emission_t_per_year) as total_emission_t_per_year,
    avg(emission_rate_kg_h)  as avg_emission_rate_per_source_kg_h,
    avg(persistence)         as avg_persistence,
    avg(observation_days)    as avg_observation_days

from {{ ref('dim_sources') }}
where basin_name in (
    {%- for cuenca in cuencas %}
    '{{ cuenca }}'{% if not loop.last %},{% endif %}
    {%- endfor %}
)
  -- Excluye anomalías del dato de origen (detectadas por assert_persistence_between_0_and_1)
  and coalesce(persistence between 0 and 1, true)
    -- Solo fuentes activas: con detecciones en los últimos 12 meses
  and last_detection_date >= dateadd(month, -12, as_of_date)
group by 1, 2, 3