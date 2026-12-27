with counts as (
    select d.data_base, count(*) as rows, countif(f.residuo_acima_0_04) as alerts
    from {{ ref('fct_credit_monthly') }} f
    left join {{ ref('dim_date') }} d on f.date_key = d.date_key
    group by d.data_base
)
select * from counts c full join {{ source('silver', 'expected') }} e on c.data_base = e.month
where c.rows is distinct from e.rows or c.alerts is distinct from e.alerts
{% if var("analytical_snapshot") != "public_local" %}
   or c.data_base = 202611
{% endif %}
