-- Dimensión: una fila por fuente en su estado actual, identificada por su pluma ancla.
-- La tasa de una fuente es una media en el tiempo (promedio de plumas × persistencia): se puede sumar.

select
    source_anchor,
    source_name,
    basin_name,
    country_iso,
    gas,
    sector_code,
    sector_group,
    plume_count,
    emission_rate_kg_h,
    emission_uncertainty_kg_h,
    emission_rate_kg_h * 8.76 as emission_t_per_year,  -- kg/h × 8.760 h/año ÷ 1.000 kg/t
    persistence,
    detection_days,
    observation_days,
    first_detection_date,
    last_detection_date,
    snapshot_date             as as_of_date

from {{ ref('int_sources_current') }}