# Diagrams

## Data flow

```mermaid
flowchart TD
    Source[Local statements and marketplace snapshots] --> Ingest[Ingest and check MD5]
    Ingest --> Warehouse[DuckDB and dbt]
    Warehouse --> Checks[Quality checks]
    Checks --> Views[Integration views]
    Views --> Annual[Finance YYYY.xlsx]
    Views --> Archive[Archive/Finance YYYY.xlsx]
    Annual --> Dashboards[DataviewJS]
    Archive --> Dashboards
    Views --> Maintenance[Archive processed inputs]
```

## Database Schema

```mermaid
erDiagram
    stg_events {
        integer id
        integer user_id
        varchar event_type
        timestamp event_ts
        integer metric_1
        integer metric_2
        timestamp created_at
    }

    core_events {
        integer id PK
        integer user_id
        varchar event_type
        timestamp event_ts
        integer metric_1
        integer metric_2
        timestamp created_at
    }

    bank_transactions{
        integer id
        integer user_id
        varchar event_type
        timestamp updated_at
        integer metric_1
        integer metric_2
    }

    meta.ingest_ledger {
        text filename PK
        bigint size
        text md5
        timestamp ingested_at
    }

    meta.export_bookmark {
        text dataset PK
        timestamp last_ts
        bigint last_id
    }

    stg_events ||--|| core_events : transforms
    core_events ||--|| bank_transactions: exports
```

## Error Handling Flow

```mermaid
graph TD
    A[File Stability Check] --> B{File Stable?}
    B -->|No| C[Skip File]
    B -->|Yes| D[Check Ledger]
    D --> E{Already Processed?}
    E -->|Yes| F[Skip File]
    E -->|No| G[Process File]
    G --> H[Update Ledger]

    I[Data Quality Check] --> J{Quality Pass?}
    J -->|No| K[Fail Pipeline]
    J -->|Yes| L[Continue Export]

    M[Export Bookmark] --> N{New Data?}
    N -->|No| O[Skip Export]
    N -->|Yes| P[Export Data]
    P --> Q[Update Bookmark]
```

## Monitoring Dashboard

```mermaid
graph TB
    subgraph "Dagster UI"
        A[Asset Status]
        B[Run History]
        C[Logs]
        D[Lineage Graph]
    end

    subgraph "Health Checks"
        E[Container Status]
        F[Database Connectivity]
        G[Export Verification]
    end

    subgraph "Logs"
        H[Dagster Logs]
        I[dbt Logs]
        J[GE Logs]
    end

    A --> E
    B --> H
    C --> I
    D --> J
```
