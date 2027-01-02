# Architecture

## System Overview

The Finance Analytics Pipeline is a local data pipeline designed to process local statements and publish annual XLSX workbooks in Obsidian.

## Core Components

### 1. Orchestration (Dagster)
- **Assets**: Modular data processing units
- **Schedules**: Automated monthly runs at 1st day of the month at 06:00
- **Dependencies**: Clear asset lineage and execution order
- **UI**: Web interface for monitoring and manual runs

### 2. Data Warehouse (DuckDB)
- **Single file**: `warehouse.duckdb` contains all data
- **ACID compliance**: Reliable data integrity
- **SQL interface**: Standard SQL queries and analytics

### 3. Transformations (dbt)
- **Staging**: Raw data normalization and type casting
- **Core**: Business logic and deduplication
- **Marts**: Final export-ready tables
- **Tests**: Data quality validation

### 4. Data Quality (Great Expectations)
- **Checkpoints**: Automated validation runs
- **Expectations**: Data quality rules and constraints
- **Reports**: Validation results and data docs
- **Integration**: Runs after dbt transformations

### 5. Exports
- **Annual workbooks** in the local vault
- **Manifests**: Export metadata (row count, MD5, timestamps)

## Data Flow

```mermaid
sequenceDiagram
    participant CSV as CSV Files
    participant Ingest as Ingest Asset
    participant DuckDB as DuckDB
    participant dbt as dbt Transform
    participant GE as Great Expectations
    participant XLSX as Annual workbook

    CSV->>Ingest: New CSV files
    Ingest->>DuckDB: Load to staging tables
    Ingest->>DuckDB: Update ingestion ledger

    dbt->>DuckDB: Read staging tables
    dbt->>DuckDB: Write core/marts tables

    GE->>DuckDB: Validate data quality
    GE->>GE: Generate validation report

    DuckDB->>XLSX: Publish Spendings, Assets and PnL
```

## File System Layout

### Host Paths (Windows-friendly)
```
Local files (To Parse, Scraped, Archive)
```

### Container Paths
```
/app/data/raw/                 # CSV import directory
/app/data/warehouse/           # DuckDB storage
```

## Volume Mounts

```yaml
volumes:
  - ./data/warehouse:/app/data/warehouse           # DuckDB persistence
```

## Idempotency Mechanisms

### 1. Ingestion Ledger
```sql
CREATE TABLE meta.ingest_ledger(
  filename TEXT PRIMARY KEY,
  size BIGINT,
  md5 TEXT,
  ingested_at timestamp
);
```

### 2. Export Bookmarks
```sql
CREATE TABLE meta.export_bookmark(
  dataset TEXT PRIMARY KEY,
  last_ts timestamp,
  last_id BIGINT
);
```

## Error Handling

### 1. File Stability
- Wait 8 seconds for file stability before processing
- Skip files that are still being written

### 2. Data Quality
- Great Expectations validates data before exports
- Failed validations prevent downstream processing

### 3. Export Reliability
- Annual reports use movement IDs to prevent duplicate transactions.

## Performance Considerations

### 1. DuckDB Optimization
- Single file reduces I/O overhead
- Columnar storage for analytics workloads
- Automatic query optimization

### 2. dbt Configuration
- Table materialization for fast reads
- 4 parallel threads for transformations
- Incremental models where applicable

### 3. Export Efficiency
- Annual reports use movement IDs to prevent duplicate transactions.
- Batch processing for large datasets

## Security

### 1. Credentials
- No credentials in version control
- Environment variables for configuration

### 2. Data Access
- Local processing only
- DuckDB file permissions controlled by host system

## Monitoring

### 1. Dagster UI
- Asset materialization status
- Run history and logs
- Dependency visualization
- Manual run triggers

### 2. Logs
- Container logs via `docker compose logs`
- Dagster execution logs
- dbt build logs
- Great Expectations validation reports

### 3. Health Checks
- Docker container health status
- DuckDB connectivity
- Export file verification
