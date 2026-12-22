select distinct date_key, competence, year(competence) as year, month(competence) as month
from {{ ref('int_sgs_enriched') }}
