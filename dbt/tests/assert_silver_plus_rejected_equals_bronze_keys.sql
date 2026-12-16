-- Custom singular dbt test:
-- Verifies that silver.emails + silver.emails_rejected row counts equal
-- the exact number of distinct bronze record keys across bronze.emails_batch and bronze.emails_stream.
-- Returns rows ONLY when there is a mismatch (test passes when 0 rows are returned).

WITH bronze_keys AS (
    SELECT uniqExact(coalesce(nullIf(email_key, ''), raw_row_hash)) AS distinct_bronze_count
    FROM {{ ref('_stg_bronze_emails') }}
),
silver_counts AS (
    SELECT
        (SELECT count() FROM {{ ref('emails') }} FINAL) AS valid_count,
        (SELECT count() FROM {{ ref('emails_rejected') }}) AS rejected_count
)
SELECT
    b.distinct_bronze_count,
    s.valid_count,
    s.rejected_count,
    (s.valid_count + s.rejected_count) AS total_silver_accounted
FROM bronze_keys AS b
CROSS JOIN silver_counts AS s
WHERE (s.valid_count + s.rejected_count) != b.distinct_bronze_count
