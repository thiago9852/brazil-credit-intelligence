with expected as (
    select date_key, count(*) as registros,
        countif(residuo_nao_zero) as residuos_nao_zero,
        countif(residuo_acima_0_04) as alertas,
        sum(residuo) as residuo_liquido, sum(residuo_absoluto) as soma_residuos_absolutos,
        max(residuo_absoluto) as max_residuo_absoluto,
        countif(residuo_absoluto = 0) as residuos_zero,
        countif(residuo_absoluto > 0 and residuo_absoluto <= 0.04) as residuos_ate_0_04,
        countif(geografia_nao_identificada) as geografia_nao_identificada,
        countif(modalidade_nao_identificada) as modalidade_nao_identificada,
        countif(risco_ausente) as risco_nulo, countif(codigo_nd) as risco_nd,
        min(silver_path) as silver_path, min(silver_sha256) as silver_sha256,
        min(bronze_sha256) as bronze_sha256, min(input_sha256) as input_sha256
    from {{ ref('fct_credit_monthly') }} join {{ ref('dim_risk') }} using (risk_key)
    group by date_key
), actual as (
    select date_key, registros, residuos_nao_zero, alertas, residuo_liquido,
        soma_residuos_absolutos, max_residuo_absoluto, residuos_zero, residuos_ate_0_04,
        geografia_nao_identificada, modalidade_nao_identificada, risco_nulo, risco_nd,
        silver_path, silver_sha256, bronze_sha256, input_sha256
    from {{ ref('mart_data_quality_monthly') }}
)
(select * from expected except all select * from actual)
union all
(select * from actual except all select * from expected)
