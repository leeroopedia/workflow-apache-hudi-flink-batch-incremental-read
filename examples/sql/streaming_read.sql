-- =============================================================================
-- Streaming Read: Continuously monitor a Hudi table for new changes
-- =============================================================================
-- This example shows how to configure a continuous streaming read that
-- monitors the Hudi timeline for new commits and emits changes in real-time.
-- Uses the FLIP-27 Source API with HoodieContinuousSplitEnumerator.
--
-- Reference: HoodieContinuousSplitEnumerator
--   (source/enumerator/HoodieContinuousSplitEnumerator.java:L50-250)
-- Reference: StreamReadMonitoringFunction
--   (source/StreamReadMonitoringFunction.java:L125-280)
-- =============================================================================

-- Step 1: Configure streaming execution
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '30000';

-- Step 2: Create the Hudi source table with streaming options
CREATE TABLE hudi_trips_streaming (
  `_hoodie_commit_time` STRING,
  `_hoodie_commit_seqno` STRING,
  `_hoodie_record_key` STRING,
  `_hoodie_partition_path` STRING,
  `_hoodie_file_name` STRING,
  `id` INT,
  `name` STRING,
  `fare` DOUBLE,
  `ts` BIGINT,
  `dt` STRING
) WITH (
  'connector' = 'hudi',
  'path' = 'hdfs:///user/hudi/trips',
  'table.type' = 'MERGE_ON_READ',
  'hoodie.table.name' = 'hudi_trips',
  'hoodie.datasource.query.type' = 'snapshot',
  'read.streaming.enabled' = 'true',
  'read.start-commit' = 'earliest',
  'read.streaming.check-interval' = '60',
  'read.streaming.skip_compaction' = 'true',
  'read.streaming.skip_clustering' = 'true',
  'read.tasks' = '4'
);

-- Step 3: Stream changes to a downstream sink
-- This query runs continuously until cancelled.
SELECT id, name, fare, ts, dt
FROM hudi_trips_streaming;

-- Step 4 (alternative): Stream into another table for ETL
-- CREATE TABLE downstream_sink (
--   `id` INT,
--   `name` STRING,
--   `fare` DOUBLE,
--   `ts` BIGINT,
--   `dt` STRING
-- ) WITH (
--   'connector' = 'kafka',
--   'topic' = 'hudi-changes',
--   'properties.bootstrap.servers' = 'localhost:9092',
--   'format' = 'json'
-- );
--
-- INSERT INTO downstream_sink
-- SELECT id, name, fare, ts, dt
-- FROM hudi_trips_streaming;
