select
    cast(data_base as integer) as data_base,
    cast(data as date) as competencia,
    cast(cliente as varchar) as cliente,
    cast(estado as varchar) as estado,
    cast(sub_regiao as varchar) as sub_regiao,
    cast(modalidade as varchar) as modalidade,
    cast(risco as varchar) as risco,
    cast(operacoes as bigint) as operacoes,
    {% for field in ['carteira', 'a_vencer_ate_90_dias', 'a_vencer_de_91_a_360_dias',
        'a_vencer_de_361_a_1080_dias', 'a_vencer_de_1081_a_1800_dias',
        'a_vencer_de_1801_a_5400_dias', 'a_vencer_acima_de_5400_dias', 'vencido_acima_de_15_dias'] %}
    cast({{ field }} as decimal(34,2)) as {{ field }},
    {% endfor %}
    silver_path,
    silver_sha256,
    bronze_sha256,
    input_sha256
from {{ source('silver', 'scr_credit') }}
