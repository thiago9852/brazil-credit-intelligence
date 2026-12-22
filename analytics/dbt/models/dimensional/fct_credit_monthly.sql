{{ config(materialized='table') }}

select
    {{ credit_key(['q.data_base', 'q.cliente', 'q.estado', 'q.sub_regiao', 'q.modalidade', 'q.risco']) }} as credit_key,
    d_date.date_key,
    d_geography.geography_key,
    d_client.client_key,
    d_modality.modality_key,
    d_risk.risk_key,
    q.operacoes,
    q.carteira,
    q.a_vencer_ate_90_dias,
    q.a_vencer_de_91_a_360_dias,
    q.a_vencer_de_361_a_1080_dias,
    q.a_vencer_de_1081_a_1800_dias,
    q.a_vencer_de_1801_a_5400_dias,
    q.a_vencer_acima_de_5400_dias,
    q.vencido_acima_de_15_dias,
    q.carteira_a_vencer,
    q.residuo,
    q.residuo_absoluto,
    q.residuo_relativo,
    q.residuo_nao_zero,
    q.residuo_acima_0_04,
    q.risco_fora_regime,
    q.geografia_nao_identificada,
    q.modalidade_nao_identificada,
    q.bloco_agregado_a_investigar,
    q.elegivel_faixa_historica,
    q.elegivel_total_nacional,
    q.comparavel_entre_regimes,
    q.silver_path,
    q.silver_sha256,
    q.bronze_sha256,
    q.input_sha256
from {{ ref('int_credit_quality') }} q
left join {{ ref('dim_date') }} d_date
    on q.data_base is not distinct from d_date.data_base
left join {{ ref('dim_geography') }} d_geography
    on q.estado is not distinct from d_geography.estado
    and q.sub_regiao is not distinct from d_geography.sub_regiao
left join {{ ref('dim_client') }} d_client
    on q.cliente is not distinct from d_client.cliente
left join {{ ref('dim_modality') }} d_modality
    on q.modalidade is not distinct from d_modality.modalidade
left join {{ ref('dim_risk') }} d_risk
    on q.regime_risco is not distinct from d_risk.regime_risco
    and q.risco is not distinct from d_risk.risco
