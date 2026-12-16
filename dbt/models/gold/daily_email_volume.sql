{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(email_date, _source)'
  )
}}

SELECT
    email_date,
    _source,
    count() AS email_count,
    uniqExact(thread_id) AS unique_threads,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    countIf(email_criticality = 'high') AS high_criticality_count
FROM {{ ref('emails') }} FINAL
GROUP BY email_date, _source
ORDER BY email_date ASC, _source ASC
