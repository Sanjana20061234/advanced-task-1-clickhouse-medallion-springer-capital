{{ config(materialized='ephemeral') }}

WITH unified_bronze AS (
    SELECT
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
        _batch_id AS _lineage_id,
        _ingested_at
    FROM {{ source('bronze', 'emails_batch') }}

    UNION ALL

    SELECT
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
        _event_id AS _lineage_id,
        _ingested_at
    FROM {{ source('bronze', 'emails_stream') }}
),

parsed AS (
    SELECT
        *,
        -- Fix 5: Repair known UTF-8/Windows-1252 mojibake sequences in subject and body
        replaceAll(
            replaceAll(
                replaceAll(
                    replaceAll(trimBoth(subject), 'â€™', '’'),
                    'â€œ', '“'
                ),
                'â€ ', '”'
            ),
            'â€”', '—'
        ) AS cleaned_subject,

        replaceAll(
            replaceAll(
                replaceAll(
                    replaceAll(message_body, 'â€™', '’'),
                    'â€œ', '“'
                ),
                'â€ ', '”'
            ),
            'â€”', '—'
        ) AS cleaned_body,

        -- Fix 2: Parse 6 timestamp formats (+00:00, Z, with/without ms, naive) as UTC DateTime64(3)
        parseDateTime64BestEffortOrNull(trimBoth(timestamp), 3, 'UTC') AS parsed_ts,

        -- Fix 3: Parse Python list strings ("['inquiry']") into Array(String) using ClickHouse SQL
        replaceAll(trimBoth(email_types), '''', '"') AS email_types_json,
        (
            match(trimBoth(email_types), '^\\[.*\\]$')
            AND isValidJSON(replaceAll(trimBoth(email_types), '''', '"'))
            AND JSONType(replaceAll(trimBoth(email_types), '''', '"')) = 'Array'
        ) AS email_types_valid_json,
        JSONExtract(replaceAll(trimBoth(email_types), '''', '"'), 'Array(String)') AS parsed_email_types,

        replaceAll(trimBoth(product_types), '''', '"') AS product_types_json,
        (
            match(trimBoth(product_types), '^\\[.*\\]$')
            AND isValidJSON(replaceAll(trimBoth(product_types), '''', '"'))
            AND JSONType(replaceAll(trimBoth(product_types), '''', '"')) = 'Array'
        ) AS product_types_valid_json,
        JSONExtract(replaceAll(trimBoth(product_types), '''', '"'), 'Array(String)') AS parsed_product_types_raw,

        toFloat64OrNull(trimBoth(customer_satisfaction)) AS parsed_satisfaction,

        -- Deterministic raw row hash for lineage & quarantine deduplication
        lower(hex(SHA256(concat(
            trimBoth(thread_id), '|',
            trimBoth(timestamp), '|',
            trimBoth(sender), '|',
            message_body
        )))) AS raw_row_hash
    FROM unified_bronze
),

enriched AS (
    SELECT
        *,
        -- Fix 4: Normalize all product name casing variants to the 5 canonical names
        arrayMap(
            x -> multiIf(
                lower(trimBoth(x)) = 'api development', 'API Development',
                lower(trimBoth(x)) = 'api monitoring', 'API Monitoring',
                lower(trimBoth(x)) = 'cloud management', 'Cloud Management',
                lower(trimBoth(x)) = 'iam service', 'IAM Service',
                lower(trimBoth(x)) = 'mercury language', 'Mercury Language',
                trimBoth(x)
            ),
            parsed_product_types_raw
        ) AS normalized_product_types,

        if(
            parsed_ts IS NOT NULL,
            concat(
                formatDateTime(assumeNotNull(parsed_ts), '%Y-%m-%dT%H:%i:%S', 'UTC'),
                '.',
                leftPad(toString(modulo(toUnixTimestamp64Milli(assumeNotNull(parsed_ts)), 1000)), 3, '0'),
                '+00:00'
            ),
            ''
        ) AS utc_timestamp_iso
    FROM parsed
),

validated AS (
    SELECT
        *,
        -- Fix 1: Build unique primary key email_key = SHA-256(thread_id|utc_timestamp_iso|sender|md5(cleaned_body))
        if(
            utc_timestamp_iso != '',
            lower(hex(SHA256(concat(
                trimBoth(thread_id), '|',
                utc_timestamp_iso, '|',
                trimBoth(sender), '|',
                lower(hex(MD5(cleaned_body)))
            )))),
            ''
        ) AS email_key,

        arrayStringConcat(
            arrayFilter(
                r -> r != '',
                [
                    if(trimBoth(subject) = '', 'empty_subject', ''),
                    if(trimBoth(sender) = '', 'empty_sender', ''),
                    if(trimBoth(receiver) = '', 'empty_receiver', ''),
                    if(trimBoth(thread_id) = '', 'empty_thread_id', ''),
                    if(trimBoth(cleaned_body) = '', 'empty_message_body', ''),
                    if(parsed_ts IS NULL, 'invalid_timestamp', ''),
                    if(trimBoth(email_status) NOT IN ('ongoing', 'completed'), 'invalid_email_status', ''),
                    if(trimBoth(email_criticality) NOT IN ('low', 'medium', 'high'), 'invalid_email_criticality', ''),
                    if(trimBoth(agent_effectivity) NOT IN ('very low', 'low', 'medium', 'high', 'very high'), 'invalid_agent_effectivity', ''),
                    if(trimBoth(agent_efficiency) NOT IN ('very low', 'low', 'medium', 'high', 'very high'), 'invalid_agent_efficiency', ''),
                    if(
                        parsed_satisfaction IS NULL
                        OR assumeNotNull(parsed_satisfaction) < -1.0
                        OR assumeNotNull(parsed_satisfaction) > 1.0,
                        'invalid_customer_satisfaction',
                        ''
                    ),
                    if(
                        NOT (
                            email_types_valid_json
                            AND notEmpty(parsed_email_types)
                            AND arrayAll(x -> x IN ('inquiry', 'issue', 'suggestion', 'other matter'), parsed_email_types)
                        ),
                        'invalid_email_types',
                        ''
                    ),
                    if(
                        NOT (
                            product_types_valid_json
                            AND notEmpty(normalized_product_types)
                            AND arrayAll(x -> x IN ('API Development', 'API Monitoring', 'Cloud Management', 'IAM Service', 'Mercury Language'), normalized_product_types)
                        ),
                        'invalid_product_types',
                        ''
                    )
                ]
            ),
            '; '
        ) AS reject_reason
    FROM enriched
)

SELECT * FROM validated
