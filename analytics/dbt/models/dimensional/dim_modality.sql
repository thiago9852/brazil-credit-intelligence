{{ config(materialized='table') }}

select distinct
    {{ credit_key(['modalidade']) }} as modality_key,
    modalidade, modalidade_nao_identificada, modalidade_nao_identificada as agrupamento_baixa_frequencia
from {{ ref('int_credit_enriched') }}
