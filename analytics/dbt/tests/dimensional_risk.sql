select * from {{ ref('dim_risk') }}
where risco_ausente is distinct from (risco is null)
   or codigo_nd is distinct from (risco is not distinct from 'N/D')
   or case regime_risco
    when 'historico' then risco is null or risco not in ('AA-C', 'D-H') or not elegivel_faixa_historica
    when 'risco_ausente_2025' then risco is not null or elegivel_faixa_historica
    when 'risco_nd_2026' then risco is distinct from 'N/D' or elegivel_faixa_historica
    else true end
