select o.*,
    sha256('sgs:series:' || cast(o.series_code as varchar)) as series_key,
    sha256('sgs:month:' || cast(o.competence as varchar)) as date_key,
    sha256('sgs:observation:' || cast(o.series_code as varchar) || ':' || cast(o.competence as varchar)) as observation_key,
    coalesce(o.series_code = 20539 and o.competence between date '2007-03-01' and date '2026-10-01', false) as candidate_20539,
    o.series_code = 20539 and o.competence < date '2007-03-01' as legacy_20539,
    o.available_at is not null and c.point_in_time = 'eligible' as point_in_time_eligible
from {{ ref('stg_sgs_observations') }} o
left join {{ source('sgs_silver', 'eligibility') }} c using (series_code)
