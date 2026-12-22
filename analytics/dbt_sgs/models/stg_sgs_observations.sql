select
    cast(series_code as integer) as series_code,
    cast(competence as date) as competence,
    original_value,
    cast(value as decimal(38,12)) as value,
    unit, periodicity,
    cast(collected_at as timestamptz) as collected_at,
    cast(available_at as timestamptz) as available_at,
    bronze_sha256, bronze_path, observation_version,
    silver_sha256, silver_manifest_sha256, bronze_manifest_sha256
from {{ source('sgs_silver', 'observations') }}
