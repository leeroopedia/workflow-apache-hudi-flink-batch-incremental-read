-- =============================================================================
-- Batch Incremental Read: Read only records changed between two commits
-- =============================================================================
-- This example demonstrates incremental reads, which return only the records
-- that were inserted, updated, or deleted between a start and end commit.
-- This is the most efficient way to implement CDC (change data capture)
-- between pipeline runs.
--
-- Reference: OptionsResolver.isIncrementalQuery()
--   (configuration/OptionsResolver.java:L391-393)
-- Reference: IncrementalInputSplits
--   (source/IncrementalInputSplits.java)
-- =============================================================================

-- Step 1: Set execution mode to batch
SET 'execution.runtime-mode' = 'batch';

-- Step 2: Create the Hudi source table with incremental options
CREATE TABLE hudi_trips_incremental (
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
  'table.type' = 'COPY_ON_WRITE',
  'hoodie.table.name' = 'hudi_trips',
  'hoodie.datasource.query.type' = 'incremental',
  'read.streaming.enabled' = 'false',
  'read.start-commit' = '20240101120000',
  'read.end-commit' = '20240115120000',
  'read.tasks' = '4'
);

-- Step 3: Read the incremental changes
-- Only records changed between the start and end commits are returned.
SELECT id, name, fare, ts, dt, _hoodie_commit_time
FROM hudi_trips_incremental
ORDER BY _hoodie_commit_time;

-- Step 4 (alternative): Read from earliest with a limit on commits
-- Using 'earliest' as start-commit reads from the beginning of the timeline.
-- DROP TABLE IF EXISTS hudi_trips_incremental;
-- CREATE TABLE hudi_trips_incremental (
--   ...same schema...
-- ) WITH (
--   ...same options...,
--   'read.start-commit' = 'earliest',
--   'read.commits.limit' = '10'
-- );
