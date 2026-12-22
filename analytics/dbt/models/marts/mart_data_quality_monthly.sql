{{ config(materialized='table', tags=['publication_candidate']) }}
{% set metrics = eligible_metrics('mart_data_quality_monthly') %}

with monthly as (
    select
        f.date_key, d.competencia, d.regime_risco, f.input_sha256, f.silver_path,
        f.silver_sha256, f.bronze_sha256,
        count(*) as registros,
        countif(f.residuo_nao_zero) as residuos_nao_zero,
        countif(f.residuo_acima_0_04) as alertas,
        sum(f.residuo) as residuo_liquido,
        sum(f.residuo_absoluto) as soma_residuos_absolutos,
        max(f.residuo_absoluto) as max_residuo_absoluto,
        countif(f.residuo_absoluto = 0) as residuos_zero,
        countif(f.residuo_absoluto > 0 and f.residuo_absoluto <= 0.04) as residuos_ate_0_04,
        countif(f.geografia_nao_identificada) as geografia_nao_identificada,
        countif(f.modalidade_nao_identificada) as modalidade_nao_identificada,
        countif(r.risco_ausente) as risco_nulo,
        countif(r.codigo_nd) as risco_nd
    from {{ ref('fct_credit_monthly') }} f
    join {{ ref('dim_date') }} d using (date_key)
    join {{ ref('dim_risk') }} r using (risk_key)
    group by all
)
select *,
    {{ diagnostic_ratio('alertas', 'registros') }} as taxa_alertas,
    'available' as disponibilidade,
    'eligible' as publication_status
from monthly
