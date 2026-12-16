CREATE DATABASE IF NOT EXISTS bronze;
CREATE DATABASE IF NOT EXISTS silver;
CREATE DATABASE IF NOT EXISTS gold;

-- Bronze Batch table: raw CSV rows loaded by Airflow (all business fields as String, no cleaning)
CREATE TABLE IF NOT EXISTS bronze.emails_batch
(
    subject String,
    sender String,
    receiver String,
    timestamp String,
    message_body String,
    thread_id String,
    email_types String,
    email_status String,
    email_criticality String,
    product_types String,
    agent_effectivity String,
    agent_efficiency String,
    customer_satisfaction String,
    _source String DEFAULT 'batch',
    _batch_id String,
    _ingested_at DateTime64(3, 'UTC'),
    _file_name String
)
ENGINE = MergeTree()
ORDER BY (_batch_id, _ingested_at, thread_id);

-- Bronze Stream table: raw live JSON events ingested via Apache NiFi (all business fields as String, no cleaning)
CREATE TABLE IF NOT EXISTS bronze.emails_stream
(
    subject String,
    sender String,
    receiver String,
    timestamp String,
    message_body String,
    thread_id String,
    email_types String,
    email_status String,
    email_criticality String,
    product_types String,
    agent_effectivity String,
    agent_efficiency String,
    customer_satisfaction String,
    event_time String DEFAULT '',
    _source String DEFAULT 'stream',
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
    _event_id String
)
ENGINE = MergeTree()
ORDER BY (_ingested_at, _event_id);
