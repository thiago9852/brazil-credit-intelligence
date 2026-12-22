with f as (select * from {{ ref('fct_sgs_monthly') }}),
actual as (
select observation_key, value, unit, observation_version, silver_sha256, silver_manifest_sha256 from {{ ref('mart_sgs_credit_stock') }}
union all
select observation_key, value, unit, observation_version, silver_sha256, silver_manifest_sha256 from {{ ref('mart_sgs_credit_conditions') }}
union all
select observation_key, value, unit, observation_version, silver_sha256, silver_manifest_sha256 from {{ ref('mart_sgs_economic_context') }}
), expected as (
select observation_key, value, unit, observation_version, silver_sha256, silver_manifest_sha256 from f
), differences as (
(select * from actual except all select * from expected)
union all
(select * from expected except all select * from actual)
)
select 'roundtrip' as issue from differences
{% if not var('isolated_input', false) %}
union all select 'reconciliation' from {{ ref('mart_sgs_reconciliation') }}
having count(*) <> 236 or countif(client_residual <> 0) <> 79 or countif(resource_residual <> 0) <> 75
or min(client_residual) <> -2 or max(client_residual) <> 2 or min(resource_residual) <> -2 or max(resource_residual) <> 2
{% endif %}
union all select 'forecast' from {{ ref('mart_sgs_forecast_dataset') }}
where available_at is not null or point_in_time_eligible or prospective_eligible
or usage <> 'retrospective_univariate_revised_only' or typeof(value) <> 'DECIMAL(38,12)'
{% if not var('isolated_input', false) %}
union all select 'forecast_count' from {{ ref('mart_sgs_forecast_dataset') }}
having count(*) <> 236 or min(competence) <> date '2007-03-01' or max(competence) <> date '2026-10-01'
union all select 'quality' from {{ ref('mart_sgs_data_quality') }}
having count(*) <> 9 or sum(observations) <> 2549 or sum(zeros) <> 19 or sum(unknown_availability) <> 2549
{% endif %}
union all select 'stock' from {{ ref('mart_sgs_credit_stock') }} s
left join f p on p.series_code=s.series_code and p.competence=s.competence-interval 1 month and p.unit=s.unit
left join f y on y.series_code=s.series_code and y.competence=s.competence-interval 12 month and y.unit=s.unit
left join f t on t.series_code=20539 and t.competence=s.competence and t.unit=s.unit and t.candidate_20539
where s.mom is distinct from (case when not s.legacy_20539 then cast((s.value-p.value)/nullif(p.value,0) as decimal(38,12)) end)
or s.yoy is distinct from (case when not s.legacy_20539 then cast((s.value-y.value)/nullif(y.value,0) as decimal(38,12)) end)
or s.share_of_total is distinct from (case when s.series_code<>20539 then cast(s.value/nullif(t.value,0) as decimal(38,12)) end)
union all select 'pp' from {{ ref('mart_sgs_credit_conditions') }} s
left join f p on p.series_code=s.series_code and p.competence=s.competence-interval 1 month
left join f y on y.series_code=s.series_code and y.competence=s.competence-interval 12 month
where s.mom_pp is distinct from s.value-p.value or s.yoy_pp is distinct from s.value-y.value

