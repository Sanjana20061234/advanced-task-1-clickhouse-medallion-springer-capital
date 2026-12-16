{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(thread_id)'
  )
}}

SELECT
    thread_id,
    count() AS email_count,
    min(email_timestamp) AS first_timestamp,
    max(email_timestamp) AS last_timestamp,
    dateDiff('second', min(email_timestamp), max(email_timestamp)) AS duration_seconds,
    round(dateDiff('second', min(email_timestamp), max(email_timestamp)) / 3600.0, 2) AS duration_hours,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    argMax(email_status, email_timestamp) AS final_email_status,
    arraySort(groupUniqArray(_source)) AS sources_present
FROM {{ ref('emails') }} FINAL
GROUP BY thread_id
ORDER BY first_timestamp ASC, thread_id ASC
