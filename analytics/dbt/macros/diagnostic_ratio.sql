{% macro diagnostic_ratio(numerator, denominator) -%}
    cast(({{ numerator }}) / nullif(({{ denominator }}), 0) as decimal(38,8))
{%- endmacro %}
