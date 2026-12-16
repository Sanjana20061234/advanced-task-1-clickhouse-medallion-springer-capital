{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(email_type)'
  )
}}

WITH exploded AS (
    SELECT
        email_key,
        email_criticality,
        customer_satisfaction,
        arrayJoin(email_types) AS email_type
    FROM {{ ref('emails') }} FINAL
),
totals AS (
    SELECT count() AS total_mentions FROM exploded
)
SELECT
    e.email_type,
    count() AS email_count,
    round(100.0 * count() / nullIf(any(t.total_mentions), 0), 2) AS pct_of_total,
    round(avg(e.customer_satisfaction), 4) AS avg_customer_satisfaction,
    countIf(e.email_criticality = 'high') AS high_criticality_count
FROM exploded AS e
CROSS JOIN totals AS t
GROUP BY e.email_type
ORDER BY email_count DESC, e.email_type ASC
