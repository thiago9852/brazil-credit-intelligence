{{ config(materialized='table') }}

select distinct
    {{ credit_key(['cliente']) }} as client_key,
    cliente, case cliente when 'PF' then 'Pessoa física' when 'PJ' then 'Pessoa jurídica' end as descricao
from {{ ref('int_credit_enriched') }}
