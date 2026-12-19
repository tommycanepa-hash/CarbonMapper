-- Hechos: una fila por pluma detectada (estado actual). Base de P1.
-- La tasa solo se informa si la pluma está cuantificada: así los promedios no se distorsionan.

select
    plume_uuid,
    plume_name,
    source_anchor,
    basin_name,
    gas,
    sector_code,
    sector_group,
    instrument,
    scene_at,
    scene_month,
    emission_version,
    is_quantified,
    case when is_quantified then emission_rate_kg_h end        as emission_rate_kg_h,
    case when is_quantified then emission_uncertainty_kg_h end as emission_uncertainty_kg_h

from {{ ref('int_plumes_enriched') }}