-- =============================================================================
-- Read-Optimized Query on MOR Table: Fast reads from base files only
-- =============================================================================
-- For MERGE_ON_READ tables, read-optimized queries skip log files and only
-- read the Parquet base files. This trades data freshness for read speed:
-- recently written/updated records in log files are not visible until the
-- next compaction cycle produces new base files.
--
-- Reference: HoodieTableSource.getBatchInputFormat()
--   (table/HoodieTableSource.java)
-- =============================================================================

SET 'execution.runtime-mode' = 'batch';

CREATE TABLE hudi_trips_read_optimized (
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
  'hoodie.datasource.query.type' = 'read_optimized',
  'read.streaming.enabled' = 'false',
  'read.tasks' = '4'
);

-- Read-optimized: only base Parquet files, no log file merge
SELECT id, name, fare, ts, dt
FROM hudi_trips_read_optimized
WHERE dt >= '2024-01-01' AND dt <= '2024-01-31'
ORDER BY fare DESC
LIMIT 50;
