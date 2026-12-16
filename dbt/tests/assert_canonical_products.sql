-- Custom singular dbt test:
-- Verifies that every element in silver.emails.product_types is normalized to one of the 5 canonical names.

SELECT
    email_key,
    product
FROM (
    SELECT
        email_key,
        arrayJoin(product_types) AS product
    FROM {{ ref('emails') }} FINAL
)
WHERE product NOT IN (
    'API Development',
    'API Monitoring',
    'Cloud Management',
    'IAM Service',
    'Mercury Language'
)
