{% macro credit_key(columns) -%}
    sha256(cast(to_json(list_value(
        {%- for column in columns %}cast({{ column }} as varchar){{ ", " if not loop.last }}{% endfor -%}
    )) as varchar))
{%- endmacro %}
