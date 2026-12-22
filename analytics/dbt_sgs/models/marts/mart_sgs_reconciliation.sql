with observations as (
    select competence, silver_manifest_sha256,
    max(value) filter (where series_code = 20539) as value_20539,
    max(observation_version) filter (where series_code = 20539) as version_20539,
    max(value) filter (where series_code = 20540) as value_20540,
    max(observation_version) filter (where series_code = 20540) as version_20540,
    max(value) filter (where series_code = 20541) as value_20541,
    max(observation_version) filter (where series_code = 20541) as version_20541,
    max(value) filter (where series_code = 20542) as value_20542,
    max(observation_version) filter (where series_code = 20542) as version_20542,
    max(value) filter (where series_code = 20593) as value_20593,
    max(observation_version) filter (where series_code = 20593) as version_20593
    from {{ ref('fct_sgs_monthly') }}
    where competence between date '2007-03-01' and date '2026-10-01'
      and series_code in (20539,20540,20541,20542,20593) and unit = 'R$ milhões'
    group by all
)
select *, value_20539 - value_20540 - value_20541 as client_residual,
    value_20539 - value_20542 - value_20593 as resource_residual
from observations
