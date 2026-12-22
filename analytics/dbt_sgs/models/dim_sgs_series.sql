select c.*, sha256('sgs:series:' || cast(c.series_code as varchar)) as series_key
from {{ source('sgs_silver', 'eligibility') }} c
