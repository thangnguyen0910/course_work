# Ad Recommendation Project

A pet-project ad recommendation system: it simulates realistic advertising data, processes it through a medallion lakehouse pipeline, and builds ML-ready feature tables for click prediction — combining offline batch history with streaming online features.

Raw data is generated synthetically with production-like traits: Zipf popularity skew, geo/category bias, concept drift, schema evolution, late arrivals, duplicates, and missing values. Core entities are **users**, **ads**, and **user–ad interactions** (impressions, clicks, conversions).

> To reproduce proof that it works (pipeline run, DataHub lineage, Airflow UI), follow [DEMO.md](quick_demo.md).

## Pipeline Overview

```mermaid
flowchart LR
    Gen[Data Generator] --> Raw[Raw landing]
    Raw --> Bronze --> Silver --> Gold
    Raw -->|batch parquet| OfflineFeat[Offline ML Features]
    Raw -->|stream JSONL| StreamFeat[Streaming ML Features]
    OfflineFeat --> StreamFeat --> Parquet[(Parquet gold)]
    Parquet --> CH[(ClickHouse)]
    Parquet --> DH[DataHub lineage]
    CH --> DH
```

| Layer | Purpose | Key tables |
|-------|---------|-----------|
| **Bronze** | Raw ingest with audit columns (`ingest_ts`, `source`, `batch_id`) | `raw_user_profile`, `raw_ad_content`, `raw_user_ad_interactions`, `raw_stream_interactions` |
| **Silver** | Dedupe, device standardization, schema backfill, unified batch + stream | `stg_user_profile`, `stg_ad_content`, `stg_user_ad_interactions` |
| **Gold** | Star schema + daily aggregates | `dim_user`, `dim_ad`, `dim_date`, `dim_event_type`, `fact_interaction`, `obt_ad_performance_daily` |

### ML Features

Feature engineering reads **directly from raw** (bypassing bronze/silver/gold) via two paths, then writes Parquet to `data/lakehouse/gold/`, publishes to **ClickHouse**, and registers lineage in **DataHub**.

| Table | Grain | Purpose |
|-------|-------|---------|
| `feat_user_offline` | user | 7d/30d activity (impressions, clicks, CTR, distinct ads) |
| `feat_ad_offline` | ad | 7d/30d performance |
| `feat_training_click` | offline impression | Click-prediction training set with `label` |
| `feat_stream_user_online` | user / minute | Rolling-window user stats (default 60 min) |
| `feat_stream_ad_online` | ad / minute | Rolling-window ad stats |
| `feat_stream_impression_enriched` | stream impression | Offline + point-in-time stream features for inference |

## Quick Start

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python scripts/run_generator.py    # 1. generate synthetic raw + stream data
python scripts/run_pipeline.py     # 2. bronze → silver → gold → features
python scripts/run_features.py     # optional: rebuild features only
```

Scripts accept `-config` for a custom YAML (default: `config/generator_config.yaml`). Output goes to `{output_dir}/` (default `data/`). When `clickhouse.enabled` / `datahub.enabled` are true (defaults), the pipeline publishes to ClickHouse and emits lineage automatically.

> The gold layer can run on **PySpark** instead of pandas — set `gold_engine: spark`.
>
> Online features can run over **Kafka** (producer + stateful consumer upserting to ClickHouse) instead of the batch JSONL job — set `stream_source: kafka`.

## Project Structure

```
config/generator_config.yaml   # Volume, skew, drift, streaming, service settings
scripts/                       # run_generator | run_pipeline | run_features | start_datahub.sh
src/
├── config.py                  # Config dataclass
├── ingestion/                 # bronze.py + generator/ (synthetic simulator)
├── transformation/            # silver.py, gold.py (star schema + OBT)
├── features/                  # offline.py, streaming.py, run.py
├── orchestration/             # pipeline.py (CLI), tasks.py (Airflow entry points)
├── metadata/                  # datasets.py (registry), lineage.py (DataHub)
└── storage/                   # lakehouse.py, clickhouse_store.py, schema.py
airflow/                       # dags/, docker-compose.yaml, Dockerfile
clickhouse/                    # docker-compose.yaml, init.sql
```

## Configuration

Key settings in `config/generator_config.yaml`:

| Setting | Default | Description |
|---------|---------|-------------|
| `n_users` / `n_ads` | 50 / 800 | Entity volume |
| `days_history` | 60 | Days of offline batch history |
| `offline_interactions_per_day` | 40,000 | Daily batch event volume |
| `base_ctr` / `base_cvr` | 0.04 / 0.08 | Simulated click / conversion rates |
| `stream_minutes` | 120 | Duration of simulated streaming window |
| `stream_feature_window_in_minutes` | 60 | Rolling window for online features |
| `drift_enabled` | true | Gradual CTR/category/device drift |
| `schema_change_after_days` | 20 | When new columns appear (`placement`, `dwell_time_ms`, …) |
| `clickhouse.enabled` / `datahub.enabled` | true | Toggle each service |
