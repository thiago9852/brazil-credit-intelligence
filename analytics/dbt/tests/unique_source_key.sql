select data_base, cliente, estado, sub_regiao, modalidade, risco
from {{ ref('stg_scr_credit') }}
group by all
having count(*) <> 1
