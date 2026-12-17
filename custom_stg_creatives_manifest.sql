{{ dbt_measure_utils.standardised_materialisation_config(
    type = 'table'
) }}
{{
    config(
        schema = 'staging',
        tags = ["custom", "staging", "creatives"],
        enabled = true
    )
}}
-- =====================================================
-- 1. RAW SOURCE
-- Creatives storage manifest written by the Herkules sync
-- Cloud Run job and ingested through Adverity.
-- =====================================================
WITH source AS (
    SELECT *
    FROM {{ source('raw_custom_creatives_manifest', 'raw_custom_creatives_manifest') }}
),
-- =====================================================
-- 2. TYPECAST
-- All columns as STRING, loaded_at as DATE.
-- loaded_at arrives as a timestamp string
-- (e.g. 2026-12-17T08:04:13+00:00); the date part is kept.
-- No filtering, deduplication or aggregation.
-- =====================================================
final AS (
    SELECT
        CAST(creatives_join_key AS STRING) AS creatives_join_key,
        CAST(download_url AS STRING) AS download_url,
        CAST(target_file_name AS STRING) AS target_file_name,
        CAST(gcs_url AS STRING) AS gcs_url,
        CAST(sharepoint_url AS STRING) AS sharepoint_url,
        SAFE.PARSE_DATE('%Y-%m-%d', LEFT(CAST(loaded_at AS STRING), 10)) AS loaded_at
    FROM source
)
SELECT *
FROM final
