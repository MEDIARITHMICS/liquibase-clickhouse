--liquibase formatted sql

--changeset test:multi-1 rollbackSplitStatements:false
CREATE TABLE ${test_db}.ms_events (id UInt8, label String) ENGINE MergeTree ORDER BY id;
-- a comment; with a semicolon
INSERT INTO ${test_db}.ms_events VALUES (1, 'semi;colon');
INSERT INTO ${test_db}.ms_events VALUES (2, 'escaped \' quote');
CREATE MATERIALIZED VIEW ${test_db}.ms_events_mv
ENGINE MergeTree ORDER BY id AS
SELECT
    id,
    coalesce(label, '') AS label, -- trailing comment
    CAST('A', 'Enum8(\'A\' = 0, \'B\' = 1)') AS kind
FROM ${test_db}.ms_events;
--rollback DROP TABLE ${test_db}.ms_events_mv;
--rollback DROP TABLE ${test_db}.ms_events;
