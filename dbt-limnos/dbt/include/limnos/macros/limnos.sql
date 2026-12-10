{#- dbt-duckdb's macros run as they are, except where the gateway can't follow them. -#}

{#- Seeds: dbt-duckdb COPYs the CSV file, which is on this machine, not the server. Insert the rows with
    bound parameters instead; the gateway writes each value into the SQL as a typed literal. -#}
{% macro limnos__load_csv_rows(model, agate_table) %}
  {{ return(default__load_csv_rows(model, agate_table)) }}
{% endmacro %}

{% macro limnos__get_batch_size() %}
  {{ return(1000) }}
{% endmacro %}

{#- Incremental models and snapshots stage rows in a temporary table, which would live in one gateway
    query slot's session only, and has no lake.schema name to check grants on. Stage them in a real table
    beside the model instead; the materializations drop it when they are done. This overrides
    dbt-duckdb's macro of the same name, which they call directly rather than through dispatch. -#}
{% macro duckdb__dispatch_temporary_relation(target_relation, batch_id='') %}
  {% set identifier = target_relation.identifier ~ '__dbt_tmp' ~ (batch_id ~ '_' if batch_id else '') ~ py_current_timestring() %}
  {% do return({'relation': target_relation.incorporate(path={'identifier': identifier}), 'temporary': false}) %}
{% endmacro %}
