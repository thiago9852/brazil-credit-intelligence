select *,
    abs(residuo) as residuo_absoluto,
    -- DuckDB divide decimais em DOUBLE. A aproximação é restrita à razão diagnóstica.
    {{ diagnostic_ratio('residuo', 'carteira') }} as residuo_relativo,
    residuo <> 0 as residuo_nao_zero,
    abs(residuo) > 0.04 as residuo_acima_0_04,
    case regime_risco
        when 'historico' then not coalesce(risco in ('AA-C', 'D-H'), false)
        when 'risco_ausente_2025' then risco is not null
        else risco is distinct from 'N/D'
    end as risco_fora_regime
from {{ ref('int_credit_enriched') }}
