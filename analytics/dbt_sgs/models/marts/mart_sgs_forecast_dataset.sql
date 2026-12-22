select competence, value, unit, observation_version, bronze_path, bronze_sha256,
    silver_sha256, silver_manifest_sha256, bronze_manifest_sha256, collected_at, available_at,
    'sgs_credit_revised_snapshot_since_2007_03' as methodology_scope,
    'retrospective_univariate_revised_only' as usage,
    false as point_in_time_eligible, false as prospective_eligible
from {{ ref('fct_sgs_monthly') }}
where series_code = 20539 and candidate_20539 and unit = 'R$ milhões'
