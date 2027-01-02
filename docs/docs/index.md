# Finance Analytics Pipeline

A local, lake-less data pipeline using Dagster + DuckDB + dbt-duckdb + Great Expectations.

## 🚀 Quick Start

```bash
# 1. Clone and setup
git clone <your-repo>
cd finance-analytics-pipeline
poetry install

# 2. Configure environment
cp env.example .env
# Set the local finance and vault paths in .env

# 3. Start the pipeline
make up

# 4. Access Dagster UI
open http://localhost:3000
```

## 📊 Pipeline Overview

```mermaid
graph TD
    A[CSV Files] --> B[Ingest to DuckDB]
    B --> C[dbt Transform]
    C --> D[Great Expectations]
    D --> F[Annual XLSX]

    B --> G[Ingestion Ledger]
    F --> H[DataviewJS]
```

## 🏗️ Architecture

- **Orchestrator**: Dagster with assets and schedules
- **Warehouse**: Single DuckDB file (no data lake)
- **Transforms**: dbt with staging → core → marts
- **Quality**: Great Expectations checkpoints
- **Exports**: Annual XLSX workbooks
- **Runtime**: Docker + docker-compose

## 📁 Project Structure

```
finance-analytics-pipeline/
├── orchestration/          # Dagster assets and schedules
├── transform/              # dbt models and tests
├── quality/               # Great Expectations
├── export/                # Export logic and tests
├── data/                  # DuckDB warehouse and exports
├── sample_data/           # Sample CSV files
└── scripts/               # Utility scripts
```

## 🔧 Key Features

- **Idempotent**: Ingestion ledger prevents duplicate processing
- **Incremental**: Workbook updates use movement IDs
- **Quality**: Data validation before exports
- **Local**: No cloud dependencies
- **Windows-friendly**: Proper path handling and Docker volumes

## 📈 Monitoring

- **Dagster UI**: http://localhost:3000
- **Asset lineage**: Visual dependency graph
- **Run history**: Success/failure tracking
- **Logs**: Detailed execution logs

## 🛠️ Development

```bash
# Lint and format
make lint
make fmt

# Run tests
make test

# Build dbt models
make dbt-build

# Clean up
make clean
```

## 📚 Documentation

- [Architecture](architecture.md) - System design and components
- [Data Model](data-model.md) - Tables, columns, and relationships
- [Runbook](runbook.md) - Operational procedures
- [Diagrams](diagrams.md) - Visual system diagrams
