with ordered as (
    select *, lag(competence) over (partition by series_code order by competence) as prior_month
    from {{ ref('int_sgs_enriched') }}
)
select * exclude (prior_month),
    value is null as missing_value,
    coalesce(value = 0, false) as zero_value,
    coalesce(competence <> prior_month + interval 1 month, false) as has_gap,
    available_at is null as availability_unknown
from ordered
