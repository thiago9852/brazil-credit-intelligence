select q.*
from {{ ref('int_sgs_quality') }} q
join {{ ref('dim_sgs_series') }} s using (series_key)
join {{ ref('dim_sgs_date') }} d using (date_key)
