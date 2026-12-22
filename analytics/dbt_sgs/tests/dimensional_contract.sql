select f.observation_key
from {{ ref('fct_sgs_monthly') }} f
left join {{ ref('dim_sgs_series') }} s using (series_key)
left join {{ ref('dim_sgs_date') }} d using (date_key)
where f.series_code is distinct from s.series_code
   or f.competence is distinct from d.competence
   or s.point_in_time is distinct from 'blocked'
   or f.series_key is distinct from sha256('sgs:series:' || cast(f.series_code as varchar))
   or f.date_key is distinct from sha256('sgs:month:' || cast(f.competence as varchar))
   or f.unit is distinct from (case
        when f.series_code = 20539 and f.competence < date '2007-03-01' then 'unidades monetárias correntes'
        when f.series_code in (20539,20540,20541,20542,20593) then 'R$ milhões'
        when f.series_code = 21082 then '%'
        when f.series_code = 20714 then '% a.a.'
        when f.series_code = 4390 then '% a.m.'
        when f.series_code = 24364 then 'índice (2022=100)'
   end)
