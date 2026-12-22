with counts as (
    select data_base, count(*) as rows, countif(residuo_acima_0_04) as alerts
    from {{ ref('int_credit_quality') }}
    group by data_base
)
select *
from counts c full join {{ source('silver', 'expected') }} e on c.data_base = e.month
where c.rows is distinct from e.rows or c.alerts is distinct from e.alerts
