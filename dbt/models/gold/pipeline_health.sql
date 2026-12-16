{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(layer, _source)'
  )
}}

SELECT
    'bronze' AS layer,
    'batch' AS _source,
    count() AS row_count,
    if(count() = 0, CAST(NULL AS Nullable(DateTime64(3, 'UTC'))), max(_ingested_at)) AS latest_ingested_at,
    if(count() = 0, CAST(NULL AS Nullable(Int64)), dateDiff('second', max(_ingested_at), now64(3, 'UTC'))) AS freshness_lag_seconds
FROM {{ source('bronze', 'emails_batch') }}

UNION ALL

SELECT
    'bronze' AS layer,
    'stream' AS _source,
    count() AS row_count,
    if(count() = 0, CAST(NULL AS Nullable(DateTime64(3, 'UTC'))), max(_ingested_at)) AS latest_ingested_at,
    if(count() = 0, CAST(NULL AS Nullable(Int64)), dateDiff('second', max(_ingested_at), now64(3, 'UTC'))) AS freshness_lag_seconds
FROM {{ source('bronze', 'emails_stream') }}

UNION ALL

SELECT
    'silver' AS layer,
    _source,
    count() AS row_count,
    max(_ingested_at) AS latest_ingested_at,
    dateDiff('second', max(_ingested_at), now64(3, 'UTC')) AS freshness_lag_seconds
FROM {{ ref('emails') }} FINAL
GROUP BY _source

UNION ALL

SELECT
    'silver_rejected' AS layer,
    _source,
    count() AS row_count,
    max(_ingested_at) AS latest_ingested_at,
    dateDiff('second', max(_ingested_at), now64(3, 'UTC')) AS freshness_lag_seconds
FROM {{ ref('emails_rejected') }}
GROUP BY _source

UNION ALL

SELECT
    'gold' AS layer,
    _source,
    sum(email_count) AS row_count,
    CAST(NULL AS Nullable(DateTime64(3, 'UTC'))) AS latest_ingested_at,
    CAST(NULL AS Nullable(Int64)) AS freshness_lag_seconds
FROM {{ ref('daily_email_volume') }}
GROUP BY _source
