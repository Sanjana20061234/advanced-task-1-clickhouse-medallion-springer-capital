-- Custom singular dbt test:
-- Verifies bronze -> silver referential completeness: every valid email_key in bronze
-- exists in silver.emails, and silver.emails has no orphan keys missing from bronze.

WITH valid_bronze_keys AS (
    SELECT DISTINCT email_key
    FROM {{ ref('_stg_bronze_emails') }}
    WHERE reject_reason = ''
),
silver_keys AS (
    SELECT DISTINCT email_key
    FROM {{ ref('emails') }} FINAL
)
SELECT
    'missing_in_silver' AS issue_type,
    b.email_key
FROM valid_bronze_keys AS b
LEFT ANTI JOIN silver_keys AS s USING (email_key)

UNION ALL

SELECT
    'orphan_in_silver' AS issue_type,
    s.email_key
FROM silver_keys AS s
LEFT ANTI JOIN valid_bronze_keys AS b USING (email_key)
