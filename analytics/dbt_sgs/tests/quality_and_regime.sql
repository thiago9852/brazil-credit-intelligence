with f as (select * from {{ ref('fct_sgs_monthly') }})
select 'quality' as failure from f
where has_gap or missing_value or available_at is not null or not availability_unknown or point_in_time_eligible
   or periodicity <> 'monthly' or typeof(value) <> 'DECIMAL(38,12)' or day(competence) <> 1
   or value is distinct from try_cast(original_value as decimal(38,12))
   or observation_version <> sha256(cast(series_code as varchar) || '|' || cast(competence as varchar) || '|' || coalesce(original_value,'null'))
   or observation_key <> sha256('sgs:observation:' || cast(series_code as varchar) || ':' || cast(competence as varchar))
   or (legacy_20539 and unit <> 'unidades monetárias correntes') or (candidate_20539 and unit <> 'R$ milhões')
{% if not var('isolated_input', false) %}
union all select 'coverage' from f having count(*) <> 2549 or countif(candidate_20539) <> 236
   or countif(legacy_20539 and zero_value) <> 19 or countif(zero_value) <> 19
{% endif %}
union all select 'duplicate' from f group by series_code, competence having count(*) <> 1
