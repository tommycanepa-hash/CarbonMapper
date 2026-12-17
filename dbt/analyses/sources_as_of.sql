-- P4: cómo se veían las fuentes de la cuenca Neuquina en una fecha dada.
{% set fecha = var('as_of', '2026-12-31') %}

select source_anchor, source_name, persistence, emission_rate_kg_h, dbt_valid_from, dbt_valid_to
from {{ ref('snap_sources') }}
where basin_name = 'Neuquen'
  and dbt_valid_from <= '{{ fecha }}'
  and (dbt_valid_to > '{{ fecha }}' or dbt_valid_to is null)