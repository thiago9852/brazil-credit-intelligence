with actual as (
    select m.*, q.registros as expected_rows, q.date_key as expected_key,
        q.silver_sha256 as expected_silver, q.silver_path as expected_path, q.bronze_sha256 as expected_bronze,
        lag(m.competencia) over (order by m.competencia) as previous,
        count(q.registros) over (partition by year(m.competencia)) as expected_months
    from {{ ref('mart_data_coverage') }} m
    left join {{ ref('mart_data_quality_monthly') }} q using (competencia)
)
select competencia from actual
where registros is distinct from expected_rows or date_key is distinct from expected_key
   or silver_sha256 is distinct from expected_silver or silver_path is distinct from expected_path
   or bronze_sha256 is distinct from expected_bronze
   or input_sha256 is distinct from '{{ var("input_sha256") }}'
   or meses_disponiveis_no_ano is distinct from expected_months
   or ano_completo is distinct from (expected_months = 12)
   or (previous is not null and previous + interval 1 month <> competencia)
   or publication_status is distinct from 'eligible'
   or disponibilidade is distinct from (case
        when expected_key is not null then 'available'
        when '{{ var("analytical_snapshot") }}' = 'incremental' and competencia = date '2026-11-01'
            then 'no_new_data' else 'not_queried' end)
union all
{% if var("analytical_snapshot") == "public_local" %}
select observed.first_month
from (
    select count(*) as total, min(competencia) as first_month, max(competencia) as last_month from actual
) observed
cross join (
    select min(competencia) as first_month, max(competencia) as last_month
    from {{ ref('mart_data_quality_monthly') }}
) expected
where observed.first_month is distinct from expected.first_month
   or observed.last_month is distinct from expected.last_month
   or observed.total <> date_diff('month', expected.first_month, expected.last_month) + 1
{% else %}
select date '2026-11-01' from actual
having count(*) <> 83 or min(competencia) <> date '2020-01-01' or max(competencia) <> date '2026-11-01'
{% endif %}
