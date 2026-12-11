{# true when the order status counts as revenue (see vars.revenue_statuses in dbt_project.yml) #}
{% macro is_revenue(status_col) -%}
    {{ status_col }} IN ('{{ var("revenue_statuses") | join("', '") }}')
{%- endmacro %}
