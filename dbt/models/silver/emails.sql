{{
  config(
    materialized='table',
    engine='ReplacingMergeTree(_ingested_at)',
    order_by='(email_key)'
  )
}}

-- Silver layer: cleaned, conformed, and deduplicated emails across batch and stream.
-- LIMIT 1 BY email_key enforces immediate query-time deduplication; ReplacingMergeTree + FINAL
-- in downstream marts protects against any subsequent incremental merges.
SELECT
    email_key,
    trimBoth(thread_id) AS thread_id,
    cleaned_subject AS subject,
    trimBoth(sender) AS sender,
    trimBoth(receiver) AS receiver,
    assumeNotNull(parsed_ts) AS email_timestamp,
    toDate(assumeNotNull(parsed_ts), 'UTC') AS email_date,
    cleaned_body AS message_body,
    parsed_email_types AS email_types,
    trimBoth(email_status) AS email_status,
    trimBoth(email_criticality) AS email_criticality,
    normalized_product_types AS product_types,
    trimBoth(agent_effectivity) AS agent_effectivity,
    trimBoth(agent_efficiency) AS agent_efficiency,
    assumeNotNull(parsed_satisfaction) AS customer_satisfaction,
    _source,
    _lineage_id,
    _ingested_at
FROM {{ ref('_stg_bronze_emails') }}
WHERE reject_reason = ''
ORDER BY _ingested_at ASC, _source ASC
LIMIT 1 BY email_key
