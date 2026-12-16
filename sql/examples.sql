-- ClickHouse-specific analytical queries against Silver & Gold Medallion tables

-- 1. Satisfaction quantiles (P10, P50, P90) and volume per product using arrayJoin + quantiles
SELECT
    product,
    count() AS emails,
    round(avg(customer_satisfaction), 4) AS avg_csat,
    round(quantiles(0.1, 0.5, 0.9)(customer_satisfaction)[1], 4) AS p10_csat,
    round(quantiles(0.1, 0.5, 0.9)(customer_satisfaction)[2], 4) AS p50_csat,
    round(quantiles(0.1, 0.5, 0.9)(customer_satisfaction)[3], 4) AS p90_csat
FROM (
    SELECT
        customer_satisfaction,
        arrayJoin(product_types) AS product
    FROM silver.emails FINAL
)
GROUP BY product
ORDER BY emails DESC;

-- 2. Weekly time-series volume & high-criticality share per source using toStartOfInterval
SELECT
    toStartOfInterval(email_timestamp, INTERVAL 7 DAY) AS week_bucket,
    _source,
    count() AS email_count,
    countIf(email_criticality = 'high') AS high_crit_count,
    round(100.0 * high_crit_count / count(), 1) AS high_crit_pct
FROM silver.emails FINAL
GROUP BY week_bucket, _source
ORDER BY week_bucket ASC, _source ASC;

-- 3. Multi-dimensional product x email_type matrix using double arrayJoin
SELECT
    product,
    email_type,
    count() AS mentions,
    round(avg(customer_satisfaction), 4) AS avg_csat
FROM silver.emails FINAL
ARRAY JOIN product_types AS product
ARRAY JOIN email_types AS email_type
GROUP BY product, email_type
ORDER BY mentions DESC
LIMIT 15;
