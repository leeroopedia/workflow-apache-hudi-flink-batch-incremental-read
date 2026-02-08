# Apache Hudi Flink Batch Incremental Read

> Read Hudi data lake tables with Apache Flink using batch snapshot, incremental change capture, and continuous streaming query modes.

## Overview

### What is this?

This workflow demonstrates how to read data from Apache Hudi tables using Apache Flink. It covers the full read pipeline: configuring the execution environment, selecting a query mode, discovering and pruning file splits, distributing work across reader tasks, reading Parquet and log files, and delivering results downstream. The workflow supports three query modes that let you choose the right trade-off between completeness, efficiency, and latency.

### Why use this?

Reading from a data lake table is not as simple as scanning a directory of files. Hudi tables have a commit timeline, partition structure, file groups with base and log files, and metadata for optimization. This workflow encapsulates the read-side complexity so you can focus on your query logic rather than the mechanics of file discovery, split assignment, and record merging.

Without this workflow, you would need to manually track which commits contain new data, resolve file groups across partitions, handle the merge of base Parquet files with delta log files (for MOR tables), and manage parallelism and checkpointing yourself.

### When to use this?

Use this workflow when you need to consume data from an existing Hudi table in a Flink job.

- **Batch snapshot**: Point-in-time analytics or ETL that needs the full latest state of the table
- **Incremental read**: Efficient change data capture (CDC) between periodic pipeline runs -- only process what changed
- **Streaming read**: Continuous real-time processing of new data arriving in the Hudi table
- **Read-optimized**: Fast reads on MOR tables by skipping log file merging (trades freshness for speed)

**Example use cases:**
- Periodic ETL that incrementally processes only new/changed records since the last run
- Real-time dashboards that stream changes from a Hudi table into a downstream sink
- Ad-hoc analytics querying the latest snapshot of a partitioned data lake table
- CDC pipelines that feed Hudi changes into Kafka, Elasticsearch, or another system

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Flink 1.17+ with Hudi connector JAR (for executing generated SQL)
- A Hudi table to read from (HDFS, S3, or local filesystem)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-hudi-flink-batch-incremental-read.git
cd workflow-apache-hudi-flink-batch-incremental-read
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full pipeline demonstration
python scripts/demonstrate_pipeline.py

# Generate SQL for a batch incremental read
python scripts/run_batch_read.py --config config/default.yaml --query-type incremental

# Generate SQL for a streaming read
python scripts/run_streaming_read.py --config config/streaming.yaml
```

---

## Project Structure

```
workflow-apache-hudi-flink-batch-incremental-read/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   ├── default.yaml              # Default batch incremental config
│   └── streaming.yaml            # Streaming read config
├── src/
│   ├── __init__.py
│   ├── read_modes/               # Query type implementations
│   │   ├── __init__.py
│   │   ├── snapshot_reader.py    # Batch snapshot reads
│   │   ├── incremental_reader.py # Incremental change reads
│   │   └── streaming_reader.py   # Continuous streaming reads
│   ├── split_management/         # File discovery and split distribution
│   │   ├── __init__.py
│   │   ├── file_index.py         # Partition and column-stats pruning
│   │   └── split_enumerator.py   # Static and continuous split assignment
│   ├── data_processing/          # Record reading and emission
│   │   ├── __init__.py
│   │   ├── split_reader.py       # COW and MOR file reading
│   │   └── record_emitter.py     # Record delivery with position tracking
│   └── utils/                    # Configuration and SQL helpers
│       ├── __init__.py
│       ├── config_loader.py      # YAML config loading and validation
│       ├── flink_options.py      # Hudi connector option builder
│       └── sql_generator.py      # Flink SQL DDL/query generation
├── scripts/
│   ├── run_batch_read.py         # CLI for batch reads
│   ├── run_streaming_read.py     # CLI for streaming reads
│   └── demonstrate_pipeline.py   # End-to-end pipeline walkthrough
└── examples/
    └── sql/
        ├── batch_snapshot_read.sql    # Snapshot query example
        ├── batch_incremental_read.sql # Incremental query example
        ├── streaming_read.sql         # Streaming query example
        └── mor_read_optimized.sql     # Read-optimized MOR query
```

**Why this structure?** The workflow follows a data pipeline pattern organized by responsibility:

- **`read_modes/`** separates the three query types (snapshot, incremental, streaming) since they have different configuration requirements and runtime behavior
- **`split_management/`** encapsulates file discovery and work distribution, mirroring the FLIP-27 Source API's split enumerator/assigner pattern
- **`data_processing/`** handles the actual data reading and emission, keeping reader logic separate from split management
- **`examples/sql/`** provides ready-to-use Flink SQL templates that can be submitted directly to a Flink SQL gateway

---

## Configuration

Configuration is loaded from YAML files in `config/`. Command-line arguments override config values.

### Key Parameters

| Parameter | Config Key | Default | Description |
|-----------|-----------|---------|-------------|
| Table path | `hudi.table.path` | (required) | HDFS/S3/local path to the Hudi table |
| Table type | `hudi.table.type` | `COPY_ON_WRITE` | `COPY_ON_WRITE` or `MERGE_ON_READ` |
| Query type | `query.type` | `snapshot` | `snapshot`, `incremental`, or `read_optimized` |
| Start commit | `query.start_commit` | `null` | Start instant for incremental reads (e.g., `20240101120000` or `earliest`) |
| End commit | `query.end_commit` | `null` | End instant (null = latest) |
| Execution mode | `flink.execution_mode` | `BATCH` | `BATCH` or `STREAMING` |
| Read parallelism | `flink.read_tasks` | `4` | Number of parallel reader tasks |
| Check interval | `flink.streaming_check_interval_sec` | `60` | Seconds between timeline polls (streaming only) |
| Data skipping | `performance.data_skipping_enabled` | `false` | Enable column statistics file pruning |
| Merge type | `merge.type` | `payload_combine` | MOR merge strategy: `skip_merge`, `payload_combine`, `record_position_merge` |

---

## Detailed Usage

### Step-by-Step Guide

The read pipeline follows six steps, matching the Hudi Flink source implementation:

#### 1. Configure Read Environment

Set the Flink execution mode (`BATCH` or `STREAMING`) and read parallelism. For streaming reads, configure checkpoint intervals.

```yaml
flink:
  execution_mode: BATCH
  read_tasks: 4
  checkpoint_interval_ms: 30000  # streaming only
```

#### 2. Define Query Type

Choose between snapshot (full latest state), incremental (changes between commits), or read-optimized (base files only for MOR). For incremental reads, specify start and end commit instants.

```yaml
query:
  type: incremental
  start_commit: "20240101120000"
  end_commit: "20240115120000"
```

#### 3. Split Discovery and Pruning

The `FileIndex` resolves which file groups to read. Three pruning tiers minimize I/O:

1. **Partition pruning**: Filters entire partitions based on WHERE predicates
2. **Bucket pruning**: For bucket-indexed tables, filters by bucket ID
3. **Column stats pruning**: Uses per-file min/max statistics to skip irrelevant files (requires `data_skipping_enabled: true`)

#### 4. Split Enumeration and Assignment

The `SplitEnumerator` distributes discovered file splits across reader subtasks:

- **Static mode** (batch): All splits enumerated at startup, round-robin assigned
- **Continuous mode** (streaming): Periodic discovery with backpressure when pending splits exceed the max

#### 5. Read and Process Data

Reader tasks consume assigned splits:

- **COW tables**: Vectorized Parquet reading via `ParquetColumnarRowSplitReader`
- **MOR tables**: Base file + log file merge via `HoodieFileGroupReader`

#### 6. Deliver Results

Records are emitted downstream with position tracking for exactly-once semantics in streaming mode.

### Advanced Options

```bash
# Override table path and query type from CLI
python scripts/run_batch_read.py \
  --config config/default.yaml \
  --table-path "s3://my-bucket/hudi/events" \
  --query-type incremental \
  --start-commit 20240101120000 \
  --columns id name fare \
  --where "fare > 10.0" \
  --limit 1000

# Streaming read with custom check interval
python scripts/run_streaming_read.py \
  --config config/streaming.yaml \
  --check-interval 10

# Full pipeline demo with debug logging
python scripts/demonstrate_pipeline.py --verbose
```

### Using the SQL Examples Directly

The `examples/sql/` directory contains ready-to-use Flink SQL statements. Submit them to a Flink SQL gateway:

```bash
# Via Flink SQL client
sql-client.sh -f examples/sql/batch_incremental_read.sql

# Via Flink REST API
curl -X POST http://localhost:8083/v1/sessions/<session-id>/statements \
  -d @examples/sql/batch_snapshot_read.sql
```

---

## Pipeline Architecture

```
                        ┌─────────────────────────┐
                        │   HoodieTableSource      │
                        │   (query type routing)   │
                        └────────────┬────────────┘
                                     │
                 ┌───────────────────┼───────────────────┐
                 ▼                   ▼                   ▼
          ┌──────────┐      ┌──────────────┐     ┌──────────────┐
          │ Snapshot  │      │ Incremental  │     │  Streaming   │
          │  Reader   │      │   Reader     │     │   Reader     │
          └─────┬────┘      └──────┬───────┘     └──────┬───────┘
                │                  │                     │
                └──────────────────┼─────────────────────┘
                                   ▼
                        ┌─────────────────────┐
                        │     FileIndex       │
                        │ (partition pruning)  │
                        │ (column stats skip)  │
                        └────────┬────────────┘
                                 ▼
                        ┌─────────────────────┐
                        │  SplitEnumerator    │
                        │ (static / continuous)│
                        └────────┬────────────┘
                                 ▼
                    ┌────────────┼────────────┐
                    ▼            ▼            ▼
              ┌──────────┐ ┌──────────┐ ┌──────────┐
              │ Reader 0 │ │ Reader 1 │ │ Reader N │
              │(Parquet) │ │(Parquet) │ │(Parquet) │
              └─────┬────┘ └─────┬────┘ └─────┬────┘
                    │            │            │
                    └────────────┼────────────┘
                                 ▼
                        ┌─────────────────────┐
                        │   RecordEmitter     │
                        │ (position tracking) │
                        └─────────────────────┘
```

---

## References

- [Apache Hudi Documentation](https://hudi.apache.org/docs/flink-quick-start-guide) -- Flink quick start guide
- [Apache Hudi Querying Data](https://hudi.apache.org/docs/querying_data) -- Query types documentation
- [Apache Hudi Source Repository](https://github.com/apache/hudi) -- Reference implementation
- [Flink FLIP-27 Source API](https://cwiki.apache.org/confluence/display/FLINK/FLIP-27%3A+Refactor+Source+Interface) -- Source framework design

### Key Source Files (Apache Hudi)

| Component | Source File |
|-----------|------------|
| Table Source entry point | `table/HoodieTableSource.java:L138-220` |
| Incremental query detection | `configuration/OptionsResolver.java:L391-393` |
| Scan context | `source/HoodieScanContext.java:L50-180` |
| File index and pruning | `source/FileIndex.java:L60-280` |
| Static split enumerator | `source/enumerator/HoodieStaticSplitEnumerator.java:L40-150` |
| Continuous split enumerator | `source/enumerator/HoodieContinuousSplitEnumerator.java:L50-250` |
| Split reader | `source/reader/function/HoodieSplitReaderFunction.java:L52-138` |
| Record emitter | `source/reader/HoodieRecordEmitter.java:L30-60` |
| Parquet reader | `table/format/cow/ParquetSplitReaderUtil.java:L50-595` |

---

## License

Apache License 2.0
