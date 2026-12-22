with enriched as (
    select *,
        cast(year(competencia) as smallint) as ano,
        cast(month(competencia) as tinyint) as mes,
        estado || ':' || sub_regiao as chave_geografica,
        case when data_base < 202501 then 'historico'
             when data_base < 202601 then 'risco_ausente_2025'
             else 'risco_nd_2026' end as regime_risco,
        estado = 'NI' or sub_regiao = 'NI' as geografia_nao_identificada,
        modalidade = 'Não Identificado' as modalidade_nao_identificada,
        cast(a_vencer_ate_90_dias + a_vencer_de_91_a_360_dias + a_vencer_de_361_a_1080_dias
            + a_vencer_de_1081_a_1800_dias + a_vencer_de_1801_a_5400_dias
            + a_vencer_acima_de_5400_dias as decimal(38,2)) as carteira_a_vencer
    from {{ ref('stg_scr_credit') }}
)
select *,
    cast(carteira - carteira_a_vencer - vencido_acima_de_15_dias as decimal(38,2)) as residuo,
    geografia_nao_identificada or modalidade_nao_identificada as bloco_agregado_a_investigar,
    data_base < 202501 and coalesce(risco in ('AA-C', 'D-H'), false) as elegivel_faixa_historica,
    false as elegivel_total_nacional,
    false as comparavel_entre_regimes
from enriched
