select series_code, silver_manifest_sha256, min(competence) as first_month, max(competence) as last_month,
    count(*) as observations, countif(zero_value) as zeros, countif(missing_value) as nulls,
    countif(has_gap) as gap_events, countif(availability_unknown) as unknown_availability,
    countif(point_in_time_eligible) as point_in_time_observations
from {{ ref('fct_sgs_monthly') }} group by all
