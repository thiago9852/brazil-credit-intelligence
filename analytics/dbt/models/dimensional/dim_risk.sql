{{ config(materialized='table') }}

select distinct
    {{ credit_key(['regime_risco', 'risco']) }} as risk_key,
    regime_risco, risco, risco is null as risco_ausente,
    risco is not distinct from 'N/D' as codigo_nd, elegivel_faixa_historica
from {{ ref('int_credit_enriched') }}
