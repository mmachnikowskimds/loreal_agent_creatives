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
-- custom_dim_creatives_mapping
-- One row per entity_hierarchy_id with a resolved creatives_join_key.
-- PBI: fact *:1 custom_dim_creatives_mapping *:1 creatives_storage_manifest
-- Join key built exactly like the Cloud Run job:
--   mediaplan_code|standardized_placement|standardized_phase|herkules_creative_name
-- herkules_creative_label: display version of herkules_creative_name
--   with the creative length appended (herkules_creative_naming_rules.md §5).
-- All strings lowercase.
-- =====================================================
WITH
-- =====================================================
-- 1. ENTITY HIERARCHY - NORMALISED CREATIVE NAME
-- herkules_creative_naming_rules.md §1.1
-- =====================================================
eh_source AS (
    SELECT
        entity_hierarchy_id,
        platform,
        LOWER(TRIM(touchpoint_funnel)) AS touchpoint_funnel,
        LOWER(TRIM(campaign_name)) AS campaign_name_lc,
        creative_name,
        CASE
            WHEN LOWER(TRIM(REGEXP_REPLACE(creative_name, r'[\s\x{00A0}]+', ' ')))
                IN ('', 'unknown')
                THEN NULL
            ELSE LOWER(TRIM(REGEXP_REPLACE(creative_name, r'[\s\x{00A0}]+', ' ')))
        END AS n
    FROM {{ ref('custom_dim__benchmark_entity_hierarchy') }}
),
-- =====================================================
-- 2. PARSING HELPERS + PLATFORM GROUP (§2.2)
-- =====================================================
eh_parsed AS (
    SELECT
        *,
        REGEXP_EXTRACT(n, r'^([^_]*)') AS seg1,
        SPLIT(n, '_') AS parts,
        CONCAT(
            REGEXP_EXTRACT(n, r'^([^_]*)'), '_',
            IFNULL(SPLIT(n, '_')[SAFE_OFFSET(1)], '')
        ) AS head,
        CASE
            WHEN platform = 'Meta Ads' THEN 'META'
            WHEN platform = 'TikTok' THEN 'TIKTOK'
            WHEN platform = 'Pinterest' THEN 'PINTEREST'
            WHEN platform = 'Snapchat' THEN 'SNAPCHAT'
            WHEN platform IN ('YouTube DV360', 'YouTube Google Ads') THEN 'YOUTUBE'
            WHEN platform IN ('Google CM360', 'Google DV360', 'Google Ads')
                AND (
                    REGEXP_CONTAINS(n, r'^yt-')
                    OR REGEXP_CONTAINS(n, r'^(bumper|unskip|skip|short|masthead)\d*-')
                    OR SPLIT(n, '_')[SAFE_OFFSET(2)] IN (
                        'bumper', 'in-stream', 'youtube-short', 'video-reach',
                        'masthead', 'youtube-masthead-ads', 'vto-instream'
                    )
                )
                THEN 'YOUTUBE'
            ELSE 'OTHER'
        END AS grp
    FROM eh_source
),
-- =====================================================
-- 3. INFLUENCER FLAG (§2.3) + OTHER SUB-PLATFORM
-- =====================================================
eh_flags AS (
    SELECT
        *,
        COALESCE(
            STRPOS(n, 'influencer-creator') > 0
            OR (grp = 'YOUTUBE' AND REGEXP_CONTAINS(n, r'^yt-(influ|influencer|creatorpromo)')),
            FALSE
        ) AS is_influencer,
        REGEXP_EXTRACT(n, r'^([a-z0-9]+)') AS herkules_other_platform
    FROM eh_parsed
),
-- =====================================================
-- 4. TYPE / ORDINAL CANDIDATES PER PLATFORM (§4)
-- BigQuery REGEXP_EXTRACT allows one capture group,
-- so type and ordinal are extracted separately.
-- =====================================================
eh_tokens AS (
    SELECT
        *,
        -- §4.1 META / §4.7 SNAPCHAT
        REGEXP_EXTRACT(head, r'(?:^|[_-])(ppla|ppl|carousel|karuzela|bim|collection)-?\d{0,2}(?:[-_]|$)')
            AS meta_type,
        REGEXP_EXTRACT(head, r'(?:^|[_-])(?:ppla|ppl|carousel|karuzela|bim|collection)-?(\d{1,2})(?:[-_]|$)')
            AS meta_ord,
        REGEXP_EXTRACT(head, r'(?:^|[_-])(ppla|bim)-?\d{0,2}(?:[-_]|$)')
            AS snap_type,
        REGEXP_EXTRACT(head, r'(?:^|[_-])(?:ppla|bim)-?(\d{1,2})(?:[-_]|$)')
            AS snap_ord,
        -- §4.2 META / TIKTOK influencer
        REGEXP_EXTRACT(n, r'^(.*?)_influencer-creator') AS mt_influencer_raw,
        -- §4.3 TIKTOK
        (
            REGEXP_CONTAINS(head, r'(?:^|[_-])(?:bim|bmi)-?\d{0,2}(?:[-_]|$)')
            OR REGEXP_CONTAINS(n, r'(?:^|_)bim\d{1,2}_(?:dmi|dmiedit|local)_')
        ) AS tt_has_bim,
        COALESCE(
            REGEXP_EXTRACT(head, r'(?:^|[_-])(?:bim|bmi)-?(\d{1,2})(?:[-_]|$)'),
            REGEXP_EXTRACT(n, r'(?:^|_)bim(\d{1,2})_(?:dmi|dmiedit|local)_')
        ) AS tt_ord,
        CASE
            WHEN REGEXP_CONTAINS(n, r'_(?:ifv|tv)-display-card(?:[_-]|$)') THEN 'display-card'
            WHEN REGEXP_CONTAINS(n, r'_(?:ifv|tv)-superlike(?:[_-]|$)') THEN 'super-like'
            WHEN REGEXP_CONTAINS(n, r'_(?:ifv|tv)-pop(?:out|up)showcase(?:[_-]|$)') THEN 'pop-out-showcase'
            WHEN REGEXP_CONTAINS(n, r'_tv(?:_|$)') THEN 'topview'
            ELSE 'in-feed'
        END AS tt_type,
        -- §4.4 YOUTUBE standard
        -- Ordinal must be attached to the keyword (yt-bumper-6-... -> bumper1).
        REGEXP_EXTRACT(seg1, r'(?:^|-)(bumper|unskippible|unskipp|unskip|skippible|skipp|skip|shorts|short|masthead)\d{0,2}(?:-|$)')
            AS yt_kw,
        REGEXP_EXTRACT(seg1, r'(?:^|-)(?:bumper|unskippible|unskipp|unskip|skippible|skipp|skip|shorts|short|masthead)(\d{1,2})(?:-|$)')
            AS yt_kw_ord,
        CASE
            WHEN parts[SAFE_OFFSET(2)] = 'bumper' THEN 'bumper'
            WHEN parts[SAFE_OFFSET(2)] = 'youtube-short' THEN 'short'
            WHEN parts[SAFE_OFFSET(2)] IN ('masthead', 'youtube-masthead-ads') THEN 'masthead'
            WHEN parts[SAFE_OFFSET(2)] IN ('in-stream', 'vto-instream')
                AND parts[SAFE_OFFSET(5)] IN ('skip', 'unskip')
                THEN parts[SAFE_OFFSET(5)]
        END AS yt_field_type,
        -- §4.6 PINTEREST
        REGEXP_EXTRACT(seg1, r'^(?:statyk|static)-?(\d{1,2})?') AS pin_static_ord,
        REGEXP_CONTAINS(seg1, r'^(?:statyk|static)') AS pin_is_static,
        REGEXP_EXTRACT(seg1, r'^video-?(\d{1,2})') AS pin_video_ord,
        CASE
            WHEN STRPOS(IFNULL(parts[SAFE_OFFSET(2)], ''), 'carousel') > 0 THEN 'carousel'
            WHEN STRPOS(IFNULL(parts[SAFE_OFFSET(2)], ''), 'max-width') > 0 THEN 'max-width-video'
            WHEN STARTS_WITH(IFNULL(parts[SAFE_OFFSET(2)], ''), 'video')
                OR STRPOS(IFNULL(parts[SAFE_OFFSET(2)], ''), 'video-pin') > 0
                THEN 'standard-video-pin'
            WHEN STRPOS(IFNULL(parts[SAFE_OFFSET(2)], ''), 'standard-pin') > 0 THEN 'standard-pin'
        END AS pin_type,
        REGEXP_EXTRACT(seg1, r'(?:^|-)(?:bim|ppla|ppl|pin|bumper)-?(\d{1,2})') AS pin_ord,
        -- §5.1 META / TIKTOK length band, anywhere in the name.
        -- Typo 16-30s is normalised to 16s-30s.
        REGEXP_REPLACE(
            REGEXP_EXTRACT(n, r'(?:^|[_-])(\d+s-or-less|\d+s-\d+s|\d+-\d+s|more-than-\d+s)(?:[_-]|$)'),
            r'^(\d+)-(\d+s)$', r'\1s-\2'
        ) AS len_band,
        -- §5.1 YOUTUBE duration: field 4 when it is 1-3 digits (15 -> 15s);
        -- fallback: number right after the format keyword in seg1 (skip1-15-16x9-aw -> 15s).
        COALESCE(
            CONCAT(REGEXP_EXTRACT(parts[SAFE_OFFSET(3)], r'^(\d{1,3})$'), 's'),
            CONCAT(
                REGEXP_EXTRACT(seg1, r'(?:^|-)(?:bumper|unskippible|unskipp|unskip|skippible|skipp|skip|shorts|short|masthead)\d{0,2}-(\d{1,3})(?:-|$)'),
                's'
            )
        ) AS yt_duration,
        -- §4.5 YOUTUBE influencer: first run of consecutive alphabetic,
        -- non-noise, non-retailer tokens in seg1 (split by '-')
        (
            SELECT STRING_AGG(tok, '' ORDER BY off)
            FROM (
                SELECT
                    *,
                    MIN(IF(cls != 'alpha' AND off > run_start, off, NULL)) OVER () AS run_end
                FROM (
                    SELECT
                        *,
                        MIN(IF(cls = 'alpha', off, NULL)) OVER () AS run_start
                    FROM (
                        SELECT
                            tok,
                            off,
                            CASE
                                WHEN tok IN (
                                    '', 'yt', 'influencer', 'influ', 'creator', 'creatorpromo',
                                    'creationpromotions', 'shorts', 'short', 'aw', 'vrc', 'cs',
                                    'cons', 'awareness', 'advocacy', 'u', 's', 'videox'
                                )
                                    OR REGEXP_CONTAINS(tok, r'^(?:video|influencervideo)?\d+[a-z]?$')
                                    OR REGEXP_CONTAINS(tok, r'^\d+x\d+$')
                                    OR REGEXP_CONTAINS(tok, r'^\d+s$')
                                    OR REGEXP_CONTAINS(tok, r'^v\d+$')
                                    THEN 'noise'
                                WHEN tok IN (
                                    'spp', 'gemini', 'doz', 'notino', 'douglas',
                                    'hebe', 'sephora', 'rossmann'
                                )
                                    THEN 'retailer'
                                WHEN REGEXP_CONTAINS(tok, r'^[a-z.]+$') THEN 'alpha'
                                ELSE 'other'
                            END AS cls
                        FROM UNNEST(SPLIT(seg1, '-')) AS tok WITH OFFSET AS off
                    )
                )
            )
            WHERE off >= run_start
                AND off < IFNULL(run_end, 9999)
        ) AS yt_influencer_raw
    FROM eh_flags
),
-- =====================================================
-- 5. HERKULES CREATIVE NAME (§4)
-- =====================================================
eh_named AS (
    SELECT
        entity_hierarchy_id,
        grp,
        is_influencer,
        len_band,
        yt_duration,
        herkules_other_platform,
        touchpoint_funnel,
        campaign_name_lc,
        CASE
            WHEN n IS NULL THEN NULL
            -- §4.2 + §1.3
            WHEN grp IN ('META', 'TIKTOK') AND is_influencer
                THEN REGEXP_REPLACE(mt_influencer_raw, r'[^a-z0-9]', '')
            -- §4.5 + §1.3
            WHEN grp = 'YOUTUBE' AND is_influencer
                THEN REGEXP_REPLACE(yt_influencer_raw, r'[^a-z0-9]', '')
            -- §4.4
            WHEN grp = 'YOUTUBE' AND yt_kw IS NOT NULL
                THEN CONCAT(
                    CASE
                        WHEN yt_kw IN ('skipp', 'skippible') THEN 'skip'
                        WHEN yt_kw IN ('unskipp', 'unskippible') THEN 'unskip'
                        WHEN yt_kw = 'shorts' THEN 'short'
                        ELSE yt_kw
                    END,
                    IFNULL(yt_kw_ord, '1')
                )
            WHEN grp = 'YOUTUBE' AND yt_field_type IS NOT NULL
                THEN CONCAT(yt_field_type, '1')
            WHEN grp = 'YOUTUBE' THEN NULL
            -- §4.1
            WHEN grp = 'META' AND meta_type IS NOT NULL
                THEN CONCAT(
                    CASE meta_type
                        WHEN 'ppl' THEN 'ppla'
                        WHEN 'karuzela' THEN 'carousel'
                        ELSE meta_type
                    END,
                    IFNULL(meta_ord, '1')
                )
            WHEN grp = 'META' THEN NULL
            -- §4.3
            WHEN grp = 'TIKTOK' AND tt_has_bim
                THEN CONCAT(tt_type, IFNULL(tt_ord, '1'))
            WHEN grp = 'TIKTOK' THEN NULL
            -- §4.6
            WHEN grp = 'PINTEREST' AND pin_is_static
                THEN CONCAT('static', IFNULL(pin_static_ord, '1'))
            WHEN grp = 'PINTEREST' AND pin_video_ord IS NOT NULL
                THEN CONCAT('video', pin_video_ord)
            WHEN grp = 'PINTEREST' AND pin_type IS NOT NULL
                THEN CONCAT(pin_type, IFNULL(pin_ord, '1'))
            WHEN grp = 'PINTEREST' THEN NULL
            -- §4.7
            WHEN grp = 'SNAPCHAT' AND snap_type IS NOT NULL
                THEN CONCAT(snap_type, IFNULL(snap_ord, '1'))
            WHEN grp = 'SNAPCHAT' THEN NULL
            -- §4.8 OTHER
            ELSE NULLIF(seg1, '')
        END AS herkules_creative_name_raw
    FROM eh_tokens
),
-- =====================================================
-- 6. STANDARDISED PLATFORM / PHASE
-- =====================================================
eh_standardized AS (
    SELECT
        entity_hierarchy_id,
        grp,
        is_influencer,
        len_band,
        yt_duration,
        campaign_name_lc,
        -- §1.3 placeholders -> NULL
        CASE
            WHEN herkules_creative_name_raw IN (
                '', 'na', 'none', 'noone', 'nd', 'puste', 'x',
                'video', 'videotest', 'instream', 'empty'
            ) THEN NULL
            ELSE herkules_creative_name_raw
        END AS herkules_creative_name,
        -- Platform -> Herkules placement name (lowercase, spaces -> '-')
        CASE
            WHEN grp = 'OTHER'
                THEN CASE
                    WHEN herkules_other_platform IN ('blix', 'ceneo', 'gazetkowo', 'wp', 'strava')
                        THEN herkules_other_platform
                    ELSE 'other'
                END
            ELSE LOWER(grp)
        END AS standardized_platform,
        -- Rules D, in order. Unmatched -> 'other' (same as Cloud Run job)
        CASE
            WHEN grp = 'YOUTUBE' THEN 'awareness-consideration'
            WHEN REGEXP_CONTAINS(IFNULL(touchpoint_funnel, ''), r'conversion|cve|cva') THEN 'conversion'
            WHEN STRPOS(IFNULL(touchpoint_funnel, ''), 'consideration') > 0 THEN 'consideration'
            WHEN STRPOS(IFNULL(touchpoint_funnel, ''), 'awareness') > 0 THEN 'awareness'
            ELSE 'other'
        END AS base_touchpoint_funnel
    FROM eh_named
),
entity_hierarchy AS (
    SELECT
        entity_hierarchy_id,
        herkules_creative_name,
        -- §5 label: name || '_' || length for META influencer, TIKTOK and YOUTUBE;
        -- name only for META standard, PINTEREST, SNAPCHAT and OTHER.
        -- NULL name -> NULL label; NULL length -> name without trailing '_'.
        CASE
            WHEN herkules_creative_name IS NULL THEN NULL
            WHEN (grp = 'META' AND is_influencer) OR grp = 'TIKTOK'
                THEN IF(len_band IS NULL, herkules_creative_name,
                        CONCAT(herkules_creative_name, '_', len_band))
            WHEN grp = 'YOUTUBE'
                THEN IF(yt_duration IS NULL, herkules_creative_name,
                        CONCAT(herkules_creative_name, '_', yt_duration))
            ELSE herkules_creative_name
        END AS herkules_creative_label,
        standardized_platform,
        -- META consideration split, from campaign_name (Herkules phase suffix):
        --   Partner: funnel field 'con-retailer' or objective '...-linkcli'
        --   BS:      funnel field 'con'          or objective '...-lpviews'
        -- Partner is checked first. Unresolved Meta consideration stays 'consideration'.
        CASE
            WHEN grp = 'META' AND base_touchpoint_funnel = 'consideration'
                THEN CASE
                    WHEN REGEXP_CONTAINS(IFNULL(campaign_name_lc, ''), r'_con-retailer(?:_|$)')
                        OR STRPOS(IFNULL(campaign_name_lc, ''), 'linkcli') > 0
                        THEN 'consideration-partner'
                    WHEN REGEXP_CONTAINS(IFNULL(campaign_name_lc, ''), r'_con(?:_|$)')
                        OR STRPOS(IFNULL(campaign_name_lc, ''), 'lpviews') > 0
                        THEN 'consideration-bs'
                    ELSE 'consideration'
                END
            ELSE base_touchpoint_funnel
        END AS standardized_touchpoint_funnel
    FROM eh_standardized
),
-- =====================================================
-- 7. FACT -> MEDIA PLAN JOIN KEYS
-- =====================================================
mediaplan_join_keys AS (
    SELECT DISTINCT
        entity_hierarchy_id,
        media_plan_join_key
    FROM {{ ref('custom_fct_multi_platform_ads') }}
    WHERE entity_hierarchy_id IS NOT NULL
),
mediaplan_bridge AS (
    SELECT DISTINCT
        media_plan_join_key,
        item_index
    FROM {{ ref('custom_dim_media-plans-bridge') }}
    WHERE media_plan_join_key IS NOT NULL
),
-- herkules_id = 2026_PL_505 -> 2026-pl-505 (lowercase, same as the job)
mediaplan AS (
    SELECT
        item_index,
        LOWER(REPLACE(herkules_id, '_', '-')) AS mediaplan_code
    FROM {{ ref('custom_rpt_media-plans') }}
),
-- =====================================================
-- 8. JOINS
-- =====================================================
joined AS (
    SELECT
        k.entity_hierarchy_id,
        mp.mediaplan_code,
        eh.standardized_platform,
        eh.standardized_touchpoint_funnel,
        eh.herkules_creative_name,
        eh.herkules_creative_label
    FROM mediaplan_join_keys AS k
    LEFT JOIN entity_hierarchy AS eh
        ON k.entity_hierarchy_id = eh.entity_hierarchy_id
    LEFT JOIN mediaplan_bridge AS b
        ON k.media_plan_join_key = b.media_plan_join_key
    LEFT JOIN mediaplan AS mp
        ON b.item_index = mp.item_index
),
-- =====================================================
-- 9. JOIN KEY - identical to the Cloud Run manifest
-- CONCAT returns NULL if any part is NULL.
-- =====================================================
keyed AS (
    SELECT
        entity_hierarchy_id,
        herkules_creative_label,
        CONCAT(
            mediaplan_code, '|',
            standardized_platform, '|',
            standardized_touchpoint_funnel, '|',
            herkules_creative_name
        ) AS creatives_join_key
    FROM joined
),
-- =====================================================
-- 10. ONE ROW PER entity_hierarchy_id
-- Keep the key only when it is unambiguous; otherwise NULL.
-- The label depends only on the entity hierarchy row, so it is
-- the same on every joined row.
-- =====================================================
final AS (
    SELECT
        entity_hierarchy_id,
        CASE
            WHEN COUNT(DISTINCT creatives_join_key) = 1
                THEN MAX(creatives_join_key)
        END AS creatives_join_key,
        MAX(herkules_creative_label) AS herkules_creative_label
    FROM keyed
    GROUP BY entity_hierarchy_id
)
-- =====================================================
-- 11. OUTPUT - only rows with a resolved key
-- Unresolved or ambiguous keys have no use in reporting, and
-- NULLs in a relationship key column cause issues in Power BI.
-- =====================================================
SELECT
    entity_hierarchy_id,
    creatives_join_key,
    herkules_creative_label
FROM final
WHERE creatives_join_key IS NOT NULL
