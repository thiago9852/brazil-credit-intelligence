select q.*
from {{ ref('mart_data_quality_monthly') }} q
left join {{ ref('dim_date') }} d using (date_key)
where q.taxa_alertas is distinct from {{ diagnostic_ratio('q.alertas', 'q.registros') }}
   or q.residuos_zero + q.residuos_ate_0_04 + q.alertas <> q.registros
   or q.residuos_nao_zero <> q.residuos_ate_0_04 + q.alertas
   or q.competencia is distinct from d.competencia
   or q.regime_risco is distinct from d.regime_risco
   or q.disponibilidade is distinct from 'available'
   or q.publication_status is distinct from 'eligible'
{% if var("analytical_snapshot") != "public_local" %}
   or (q.competencia = date '2026-10-01' and
       (q.alertas <> 1385 or q.registros <> 1622 or q.residuo_liquido <> 1.99
       or q.soma_residuos_absolutos <> 146472.33))
{% endif %}
