{{ config(materialized='table') }}

select distinct
    {{ credit_key(['estado', 'sub_regiao']) }} as geography_key,
    estado, sub_regiao, geografia_nao_identificada, not geografia_nao_identificada as identificada
from {{ ref('int_credit_enriched') }}
