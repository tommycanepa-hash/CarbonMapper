-- P1: detecciones por cuenca, gas, grupo de sector y mes de observación.
-- Sobre plumas se cuenta y se promedia; nunca se suma (son tasas instantáneas).

select
    basin_name,
    gas,
    sector_group,
    scene_month,
    count(*)                   as detections,
    count(emission_rate_kg_h)  as quantified_detections,
    avg(emission_rate_kg_h)    as avg_emission_rate_kg_h,
    median(emission_rate_kg_h) as median_emission_rate_kg_h,
    max(emission_rate_kg_h)    as max_emission_rate_kg_h

from {{ ref('fct_plumes') }}
group by 1, 2, 3, 4