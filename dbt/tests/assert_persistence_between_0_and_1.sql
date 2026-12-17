-- La persistencia es detecciones / observaciones: tiene que estar entre 0 y 1.
-- Una anomalía aislada del dato de origen se reporta como advertencia;
-- más de 10 indican un cambio en la fuente y frenan el pipeline.
{{ config(severity='error', warn_if='>0', error_if='>10') }}

select source_anchor, source_name, persistence, detection_days, observation_days
from {{ ref('dim_sources') }}
where persistence < 0 or persistence > 1