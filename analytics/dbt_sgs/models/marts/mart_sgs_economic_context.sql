select f.*, case when series_code = 24364 then 'current_revised_base_2022' else 'effective_monthly_rate' end as interpretation
from {{ ref('fct_sgs_monthly') }} f where series_code in (4390,24364)
