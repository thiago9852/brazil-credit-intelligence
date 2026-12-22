{% macro eligible_metrics(model_name) %}
    {% set metrics = var('publication_metrics', {}) %}
    {% if model_name not in metrics or not metrics[model_name] %}
        {{ exceptions.raise_compiler_error('Mart sem métricas elegíveis: ' ~ model_name) }}
    {% endif %}
    {{ return(metrics[model_name]) }}
{% endmacro %}
