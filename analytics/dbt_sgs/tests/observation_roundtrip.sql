with a as (select * from {{ source('sgs_silver', 'observations') }}),
actual as (select series_code, competence, original_value, value, unit, periodicity, collected_at,
available_at, bronze_sha256, bronze_path, observation_version,
silver_sha256, silver_manifest_sha256, bronze_manifest_sha256 from {{ ref('fct_sgs_monthly') }})
(select * from a except all select * from actual)
union all
(select * from actual except all select * from a)
