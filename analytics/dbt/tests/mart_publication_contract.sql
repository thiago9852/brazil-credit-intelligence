{% if execute %}
    {% set declared = var('publication_metrics', {}) %}
    {% set actual = [] %}
    {% for node in graph.nodes.values() %}
        {% if node.resource_type == 'model' and (node.name.startswith('mart_') or 'publication_candidate' in node.tags) %}
            {% if 'publication_candidate' not in node.tags or node.name not in declared %}
                {{ exceptions.raise_compiler_error('Mart fora do catálogo elegível: ' ~ node.name) }}
            {% endif %}
            {% do actual.append(node.name) %}
        {% endif %}
    {% endfor %}
    {% if actual | sort != declared.keys() | list | sort %}
        {{ exceptions.raise_compiler_error('Catálogo e marts divergem') }}
    {% endif %}
{% endif %}
select 1 where false
