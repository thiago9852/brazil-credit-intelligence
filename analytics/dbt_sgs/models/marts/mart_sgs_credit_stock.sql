with facts as (select * from {{ ref('fct_sgs_monthly') }} where series_code in (20539,20540,20541,20542,20593))
select f.*, true as nominal,
    case when f.competence >= date '2007-03-01' then cast((f.value - p1.value) / nullif(p1.value,0) as decimal(38,12)) end as mom,
    case when f.competence >= date '2008-03-01' then cast((f.value - p12.value) / nullif(p12.value,0) as decimal(38,12)) end as yoy,
    case when f.series_code <> 20539 and f.unit = t.unit then cast(f.value / nullif(t.value,0) as decimal(38,12)) end as share_of_total,
    case when f.legacy_20539 then 'diagnostic_legacy' else 'eligible_descriptive' end as use_status
from facts f
left join facts p1 on p1.series_code = f.series_code
    and p1.competence = f.competence - interval 1 month and p1.unit = f.unit
left join facts p12 on p12.series_code = f.series_code
    and p12.competence = f.competence - interval 12 month and p12.unit = f.unit
left join facts t on t.series_code = 20539 and t.competence = f.competence and t.candidate_20539
