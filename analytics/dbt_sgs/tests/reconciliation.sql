with monthly as (
    select competence,
        max(value) filter (where series_code = 20539) as total,
        max(value) filter (where series_code = 20540) as pj,
        max(value) filter (where series_code = 20541) as pf,
        max(value) filter (where series_code = 20542) as livres,
        max(value) filter (where series_code = 20593) as direcionados
    from {{ ref('fct_sgs_monthly') }}
    where competence between date '2007-03-01' and date '2026-10-01'
    group by competence
), diffs as (
    select total - pj - pf as by_client, total - livres - direcionados as by_source from monthly
)
select 1 from diffs
{% if var('isolated_input', false) %}
where (by_client is not null and abs(by_client) > 2)
   or (by_source is not null and abs(by_source) > 2)
{% else %}
having count(*) <> 236 or count(by_client) <> 236 or count(by_source) <> 236
    or countif(by_client <> 0) <> 79 or countif(by_source <> 0) <> 75
    or min(by_client) <> -2 or max(by_client) <> 2 or min(by_source) <> -2 or max(by_source) <> 2

{% endif %}
