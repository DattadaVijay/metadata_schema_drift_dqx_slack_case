CREATE CATALOG IF NOT EXISTS kpmg_demo;
CREATE SCHEMA IF NOT EXISTS kpmg_demo.control;
CREATE SCHEMA IF NOT EXISTS kpmg_demo.bronze;

CREATE TABLE IF NOT EXISTS kpmg_demo.control.config_load_table (
    TableName STRING,
    LoadFlag STRING,
    LastApprovedSchema STRING,
    LastLoadTimestamp TIMESTAMP
);

INSERT INTO kpmg_demo.control.config_load_table
SELECT * FROM (
    SELECT 'source_customer' AS TableName, 'Yes' AS LoadFlag, CAST(NULL AS STRING) AS LastApprovedSchema, CAST(NULL AS TIMESTAMP) AS LastLoadTimestamp
    UNION ALL SELECT 'source_orders', 'Yes', NULL, NULL
    UNION ALL SELECT 'source_staging_temp', 'No', NULL, NULL
)
WHERE NOT EXISTS (SELECT 1 FROM kpmg_demo.control.config_load_table);

CREATE TABLE IF NOT EXISTS kpmg_demo.control.quarantine_log (
    TableName STRING,
    IssueDetected STRING,
    ExpectedSchema STRING,
    ActualSchema STRING,
    DetectedAt TIMESTAMP
);

CREATE VOLUME IF NOT EXISTS kpmg_demo.default.checkpoints;