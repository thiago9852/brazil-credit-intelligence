select 'date' as dimension from {{ ref('dim_date') }} group by data_base having count(*) <> 1
union all
select 'geography' as dimension from {{ ref('dim_geography') }} group by estado, sub_regiao having count(*) <> 1
union all
select 'client' as dimension from {{ ref('dim_client') }} group by cliente having count(*) <> 1
union all
select 'modality' as dimension from {{ ref('dim_modality') }} group by modalidade having count(*) <> 1
union all
select 'risk' as dimension from {{ ref('dim_risk') }} group by regime_risco, risco having count(*) <> 1
