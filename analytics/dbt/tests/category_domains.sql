select *
from {{ ref('stg_scr_credit') }}
where estado not in ('AC','AL','AM','AP','BA','CE','DF','ES','GO','MA','MG','MS','MT','NI','PA',
                      'PB','PE','PI','PR','RJ','RN','RO','RR','RS','SC','SE','SP','TO')
   or not regexp_full_match(sub_regiao, '[0-9]{2}|NI')
   or modalidade not in ('Capital de Giro', 'Cartão de Crédito', 'Cheque Especial e Conta Garantida',
        'Comércio Exterior', 'Empréstimo com Consignação em Folha', 'Empréstimo sem Consignação em Folha',
        'Financiamento de Infraestrutura/Desenvolvimento/Projeto e Outros Créditos', 'Habitacional',
        'Investimento', 'Não Identificado', 'Operações com Recebíveis', 'Outros Créditos',
        'Rural e Agroindustrial', 'Veículos')
