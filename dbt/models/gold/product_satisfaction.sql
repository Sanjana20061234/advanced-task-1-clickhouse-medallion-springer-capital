{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(product)'
  )
}}

SELECT
    product,
    count() AS email_count,
    uniqExact(thread_id) AS unique_threads,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    round(min(customer_satisfaction), 4) AS min_customer_satisfaction,
    round(max(customer_satisfaction), 4) AS max_customer_satisfaction,
    countIf(email_status = 'completed') AS completed_count,
    countIf(email_status = 'ongoing') AS ongoing_count
FROM (
    SELECT
        thread_id,
        customer_satisfaction,
        email_status,
        arrayJoin(product_types) AS product
    FROM {{ ref('emails') }} FINAL
)
GROUP BY product
ORDER BY email_count DESC, product ASC
