{{ config(materialized='table', tags=['publication_candidate']) }}
{% set metrics = eligible_metrics('mart_data_coverage') %}

with calendar as (
    {% if var("analytical_snapshot") == "public_local" %}
    select cast(month as date) as competencia
    from (
        select min(competencia) as first_month, max(competencia) as last_month
        from {{ ref('mart_data_quality_monthly') }}
    ) bounds
    cross join lateral generate_series(first_month, last_month, interval 1 month) as months(month)
    {% else %}
    select cast(value as date) as competencia
    from generate_series(date '2020-01-01', date '2026-11-01', interval 1 month) as months(value)
    {% endif %}
), coverage as (
    select c.competencia, q.date_key, q.registros, q.silver_path, q.silver_sha256, q.bronze_sha256,
        '{{ var("input_sha256") }}' as input_sha256,
        coalesce(q.regime_risco, case when c.competencia < date '2025-01-01' then 'historico'
            when c.competencia < date '2026-01-01' then 'risco_ausente_2025' else 'risco_nd_2026' end) as regime_risco,
        case when q.date_key is not null then 'available'
            when '{{ var("analytical_snapshot") }}' = 'incremental' and c.competencia = date '2026-11-01'
                then 'no_new_data'
            else 'not_queried' end as disponibilidade
    from calendar c left join {{ ref('mart_data_quality_monthly') }} q using (competencia)
)
select *,
    count(registros) over (partition by year(competencia)) as meses_disponiveis_no_ano,
    count(registros) over (partition by year(competencia)) = 12 as ano_completo,
    'eligible' as publication_status
from coverage
