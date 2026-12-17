{{ dbt_measure_utils.standardised_materialisation_config(
    type = 'table'
) }}
{{
    config(
        schema = 'analytics',
        tags = ['custom', 'analytics', 'creatives'],
        enabled = true
    )
}}
-- =====================================================
-- 1. SOURCE - STAGED CREATIVES MANIFEST
-- =====================================================
WITH custom_stg_creatives_manifest AS (
    SELECT *
    FROM {{ ref('custom_stg_creatives_manifest') }}
)
-- =====================================================
-- 2. FINAL ANALYTICS REPORT
-- Staging table as is.
-- PBI: custom_dim_creatives_mapping *:1 custom_rpt_creatives_manifest
--      (creatives_join_key)
-- =====================================================
SELECT *
FROM custom_stg_creatives_manifest
