{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(_ingested_at, raw_row_hash)'
  )
}}

-- Quarantine table for records failing silver data quality / contract rules.
SELECT
    coalesce(nullIf(email_key, ''), raw_row_hash) AS quarantine_key,
    raw_row_hash,
    reject_reason,
    subject,
    sender,
    receiver,
    timestamp,
    message_body,
    thread_id,
    email_types,
    email_status,
    email_criticality,
    product_types,
    agent_effectivity,
    agent_efficiency,
    customer_satisfaction,
    _source,
    _lineage_id,
    _ingested_at
FROM {{ ref('_stg_bronze_emails') }}
WHERE reject_reason != ''
ORDER BY _ingested_at ASC, _source ASC
LIMIT 1 BY quarantine_key
