with facts as (select * from {{ ref('fct_sgs_monthly') }} where series_code in (21082,20714))
select f.*, f.value - p1.value as mom_pp, f.value - p12.value as yoy_pp
from facts f
left join facts p1 on p1.series_code = f.series_code
    and p1.competence = f.competence - interval 1 month and p1.unit = f.unit
left join facts p12 on p12.series_code = f.series_code
    and p12.competence = f.competence - interval 12 month and p12.unit = f.unit
