-- =============================================================================
-- Batch Snapshot Read: Read the latest committed state of a Hudi COW table
-- =============================================================================
-- This example shows how to read the latest snapshot of a COPY_ON_WRITE
-- Hudi table using Flink SQL. All committed records are returned.
--
-- Reference: HoodieTableSource.getScanRuntimeProvider()
--   (table/HoodieTableSource.java:L138-220)
-- =============================================================================

-- Step 1: Set execution mode to batch
SET 'execution.runtime-mode' = 'batch';

-- Step 2: Create the Hudi source table
CREATE TABLE hudi_trips_snapshot (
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
  'hoodie.datasource.query.type' = 'snapshot',
  'read.streaming.enabled' = 'false',
  'read.tasks' = '4'
);

-- Step 3: Query the latest snapshot
SELECT id, name, fare, ts, dt
FROM hudi_trips_snapshot
WHERE dt = '2024-01-15'
ORDER BY ts DESC
LIMIT 100;
