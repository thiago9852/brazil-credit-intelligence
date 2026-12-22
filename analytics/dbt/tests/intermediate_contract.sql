select q.*
from {{ ref('int_credit_quality') }} q
join {{ source('silver', 'scr_credit') }} s
    on q.data_base = s.data_base and q.cliente = s.cliente and q.estado = s.estado
    and q.sub_regiao = s.sub_regiao and q.modalidade = s.modalidade
    and q.risco is not distinct from s.risco
where q.carteira_a_vencer is distinct from s.carteira_a_vencer
   or q.residuo is distinct from s.diferenca_carteira
   or q.residuo_acima_0_04 is distinct from s.residuo_acima_0_04
   or q.chave_geografica is distinct from (s.estado || ':' || s.sub_regiao)
   or q.competencia is distinct from make_date(q.ano, q.mes, 1)
   or q.data_base <> cast(q.ano as integer) * 100 + q.mes
   or q.elegivel_total_nacional or q.comparavel_entre_regimes
   or ((q.carteira = 0) is distinct from (q.residuo_relativo is null))
   or q.risco_fora_regime
