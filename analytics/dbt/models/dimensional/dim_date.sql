{{ config(materialized='table') }}

select distinct
    {{ credit_key(['data_base']) }} as date_key,
    data_base, competencia, ano, mes,
    list_extract(['janeiro','fevereiro','março','abril','maio','junho','julho','agosto','setembro','outubro','novembro','dezembro'], mes) as nome_mes,
    cast(quarter(competencia) as tinyint) as trimestre,
    cast(case when mes <= 6 then 1 else 2 end as tinyint) as semestre,
    competencia as inicio_mes, last_day(competencia) as fim_mes,
    regime_risco, true as disponivel
from {{ ref('int_credit_enriched') }}
