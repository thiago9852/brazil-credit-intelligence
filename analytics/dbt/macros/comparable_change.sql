{% macro comparable_change(current, previous, current_date, previous_date, months, current_regime, previous_regime) -%}
    case when {{ previous_date }} + interval '{{ months }} months' = {{ current_date }}
        and {{ current_regime }} = {{ previous_regime }}
        then {{ diagnostic_ratio(current ~ ' - ' ~ previous, previous) }}
    end
{%- endmacro %}

{% macro stock_period(relation, cutoff) -%}
    select year(competencia) as ano, {{ cutoff }} as mes_limite,
        count(saldo) as meses_com_saldo,
        count(distinct month(competencia)) = {{ cutoff }}
            and count(saldo) = {{ cutoff }} and count(distinct regime) = 1 as periodo_comparavel,
        max(case when month(competencia) = {{ cutoff }} then saldo end) as saldo_fechamento,
        case when periodo_comparavel then cast(avg(saldo) as decimal(38,8)) end as saldo_medio
    from {{ relation }}
    where month(competencia) <= {{ cutoff }}
    group by year(competencia)
{%- endmacro %}
