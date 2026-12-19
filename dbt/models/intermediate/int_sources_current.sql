-- Estado actual de cada fuente: el snapshot más reciente.

select *
from {{ ref('int_sources_with_anchor') }}
where snapshot_date = (select max(snapshot_date) from {{ ref('int_sources_with_anchor') }})