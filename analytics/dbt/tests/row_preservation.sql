{% set original = 'data_base, cliente, estado, sub_regiao, modalidade, risco, operacoes, carteira,
    a_vencer_ate_90_dias, a_vencer_de_91_a_360_dias, a_vencer_de_361_a_1080_dias,
    a_vencer_de_1081_a_1800_dias, a_vencer_de_1801_a_5400_dias, a_vencer_acima_de_5400_dias,
    vencido_acima_de_15_dias, silver_path, silver_sha256, bronze_sha256, input_sha256' %}
with source_rows as (
    select {{ original }}, data as competencia from {{ source('silver', 'scr_credit') }}
), staged as (
    select {{ original }}, competencia from {{ ref('stg_scr_credit') }}
), enriched as (
    select {{ original }}, competencia from {{ ref('int_credit_enriched') }}
), quality as (
    select {{ original }}, competencia from {{ ref('int_credit_quality') }}
)
(select * from source_rows except all select * from staged)
union all (select * from staged except all select * from source_rows)
union all (select * from staged except all select * from enriched)
union all (select * from enriched except all select * from staged)
union all (select * from enriched except all select * from quality)
union all (select * from quality except all select * from enriched)
