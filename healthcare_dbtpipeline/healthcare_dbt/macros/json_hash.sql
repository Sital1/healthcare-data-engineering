{#-
    Change-detection hash over a list of columns.

    Serialising through JSON rather than concatenating keeps NULL distinct
    from the empty string -- a plain concat with a separator would collide
    ('a', NULL) with ('a', '') and hide a real change. jsonb_build_array is
    the Postgres counterpart of Snowflake's TO_JSON(ARRAY_CONSTRUCT(...)):
    it preserves element types and renders SQL NULL as JSON null.

    Only ever call this on columns whose text form is stable. Dates and
    strings are fine. A timestamptz renders in the session time zone, so a
    hash over one is only as stable as the session's TimeZone setting --
    none of the SCD2 column sets include a timestamptz, and none should.

        {{ json_hash(scd2_cols) }}          -> MD5(jsonb_build_array(a, b)::text)
        {{ json_hash(scd2_cols, 'src') }}   -> MD5(jsonb_build_array(src.a, src.b)::text)
-#}
{% macro json_hash(cols, alias=none) -%}
MD5(jsonb_build_array({% for c in cols %}{% if alias %}{{ alias }}.{% endif %}{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})::text)
{%- endmacro %}
