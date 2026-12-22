with reconstructed as (
    select f.*, d_date.data_base, d_date.competencia, d_client.cliente,
        d_geography.estado, d_geography.sub_regiao, d_modality.modalidade,
        d_risk.risco, d_risk.regime_risco
    from {{ ref('fct_credit_monthly') }} f
    left join {{ ref('dim_date') }} d_date on f.date_key = d_date.date_key
    left join {{ ref('dim_geography') }} d_geography on f.geography_key = d_geography.geography_key
    left join {{ ref('dim_client') }} d_client on f.client_key = d_client.client_key
    left join {{ ref('dim_modality') }} d_modality on f.modality_key = d_modality.modality_key
    left join {{ ref('dim_risk') }} d_risk on f.risk_key = d_risk.risk_key
), expected as (
    select *, {{ credit_key(['data_base', 'cliente', 'estado', 'sub_regiao', 'modalidade', 'risco']) }} as credit_key
    from {{ ref('int_credit_quality') }}
)
select e.credit_key as expected_key, r.credit_key as actual_key
from expected e full join reconstructed r using (credit_key)
where e.credit_key is null or r.credit_key is null
   or e.data_base is distinct from r.data_base
   or e.cliente is distinct from r.cliente
   or e.estado is distinct from r.estado
   or e.sub_regiao is distinct from r.sub_regiao
   or e.modalidade is distinct from r.modalidade
   or e.risco is distinct from r.risco
   or e.competencia is distinct from r.competencia
   or e.regime_risco is distinct from r.regime_risco
   or e.operacoes is distinct from r.operacoes
   or e.carteira is distinct from r.carteira
   or e.a_vencer_ate_90_dias is distinct from r.a_vencer_ate_90_dias
   or e.a_vencer_de_91_a_360_dias is distinct from r.a_vencer_de_91_a_360_dias
   or e.a_vencer_de_361_a_1080_dias is distinct from r.a_vencer_de_361_a_1080_dias
   or e.a_vencer_de_1081_a_1800_dias is distinct from r.a_vencer_de_1081_a_1800_dias
   or e.a_vencer_de_1801_a_5400_dias is distinct from r.a_vencer_de_1801_a_5400_dias
   or e.a_vencer_acima_de_5400_dias is distinct from r.a_vencer_acima_de_5400_dias
   or e.vencido_acima_de_15_dias is distinct from r.vencido_acima_de_15_dias
   or e.carteira_a_vencer is distinct from r.carteira_a_vencer
   or e.residuo is distinct from r.residuo
   or e.residuo_absoluto is distinct from r.residuo_absoluto
   or e.residuo_relativo is distinct from r.residuo_relativo
   or e.residuo_nao_zero is distinct from r.residuo_nao_zero
   or e.residuo_acima_0_04 is distinct from r.residuo_acima_0_04
   or e.risco_fora_regime is distinct from r.risco_fora_regime
   or e.geografia_nao_identificada is distinct from r.geografia_nao_identificada
   or e.modalidade_nao_identificada is distinct from r.modalidade_nao_identificada
   or e.bloco_agregado_a_investigar is distinct from r.bloco_agregado_a_investigar
   or e.elegivel_faixa_historica is distinct from r.elegivel_faixa_historica
   or e.elegivel_total_nacional is distinct from r.elegivel_total_nacional
   or e.comparavel_entre_regimes is distinct from r.comparavel_entre_regimes
   or e.silver_path is distinct from r.silver_path
   or e.silver_sha256 is distinct from r.silver_sha256
   or e.bronze_sha256 is distinct from r.bronze_sha256
   or e.input_sha256 is distinct from r.input_sha256
