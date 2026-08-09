# Enterprise Cloud Data Warehouse for Music Streaming Analytics

[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.6-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Amazon Redshift](https://img.shields.io/badge/Amazon%20Redshift-Analytics-FF9900?logo=amazon-aws&logoColor=white)](https://aws.amazon.com/redshift/)
[![Amazon S3](https://img.shields.io/badge/Amazon%20S3-Data%20Lake-569A31?logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![SQL](https://img.shields.io/badge/SQL-Redshift-4479A1?logo=postgresql&logoColor=white)](https://aws.amazon.com/redshift/)

> Orchestrated ETL for music streaming analytics — ingest raw event and song metadata from S3, transform into a Redshift star schema, and enforce data quality with reusable Airflow operators.

---

## Table of Contents

- [Executive Summary](#executive-summary)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Data Model](#data-model)
- [Pipeline Workflow](#pipeline-workflow)
- [Features](#features)
- [Performance Considerations](#performance-considerations)
- [Running Locally](#running-locally)
- [Future Improvements](#future-improvements)
- [Lessons Learned](#lessons-learned)
- [Repository Structure](#repository-structure)
- [Screenshots](#screenshots)
- [Why This Project Matters](#why-this-project-matters)

---

## Executive Summary

Music streaming platforms generate continuous streams of user activity and catalog metadata. Without a reliable warehouse pipeline, product, growth, and data science teams are forced to query raw JSON logs — slow, inconsistent, and unsuitable for recurring analytics.

This project delivers an **end-to-end cloud data warehouse pipeline** that:

| Business Need | How This Pipeline Addresses It |
|---|---|
| Trusted listening analytics | Transforms raw events into a curated `songplays` fact table |
| Consistent dimensional context | Maintains user, song, artist, and time dimensions |
| Operational reliability | Orchestrates ETL with Airflow retries, logging, and quality gates |
| Analyst-ready data | Exposes a star schema optimized for BI and ad-hoc SQL |

**Value generated**

- **Faster time-to-insight** — analysts query dimensional models instead of nested JSON
- **Lower operational risk** — automated quality checks fail the pipeline when row counts or null constraints break expectations
- **Reusable engineering patterns** — custom Airflow operators encapsulate staging, fact loads, dimension loads, and validation
- **Cloud-native scale** — S3 as the landing zone and Redshift `COPY` for bulk parallel ingest

Built as a production-style reference implementation for engineering managers and hiring teams evaluating data platform design skills.

---

## Architecture

```mermaid
flowchart TB
    subgraph Sources["Source Systems"]
        APP["Music App Event Logs<br/>(JSON, partitioned by year/month)"]
        CAT["Song Catalog Metadata<br/>(JSON, Million Song Dataset subset)"]
    end

    subgraph Lake["Object Storage"]
        S3["Amazon S3<br/>log-data / song-data / JSONPaths"]
    end

    subgraph Orchestration["Orchestration Layer"]
        AF["Apache Airflow 2.6<br/>CeleryExecutor · Docker Compose"]
        PG["PostgreSQL<br/>Airflow Metadata"]
        REDIS["Redis<br/>Celery Broker"]
    end

    subgraph Warehouse["Analytics Warehouse — Amazon Redshift"]
        STG["Staging Layer<br/>staging_events · staging_songs"]
        XFORM["Transformation Layer<br/>Custom Operators + SQL"]
        STAR["Star Schema<br/>fact_songplays + dimensions"]
    end

    subgraph Consumers["Downstream"]
        BI["BI / Reporting / Ad-hoc SQL"]
    end

    APP --> S3
    CAT --> S3
    S3 -->|"Redshift COPY"| STG
    AF --> STG
    AF --> XFORM
    AF --> STAR
    PG -.-> AF
    REDIS -.-> AF
    STG --> XFORM --> STAR --> BI
```

**Design intent:** keep raw data immutable in S3, stage into Redshift for bulk load throughput, transform into analytics-friendly tables, and gate publication with SQL-based quality checks before the DAG completes.

---

## Technology Stack

| Layer | Technology | Role |
|:---|:---|:---|
| Language | ![Python](https://img.shields.io/badge/-Python-3776AB?logo=python&logoColor=white) | Custom operators, DAG definitions, configuration |
| Query | ![SQL](https://img.shields.io/badge/-SQL-4479A1?logo=postgresql&logoColor=white) | Staging DDL, transformations, quality tests |
| Orchestration | ![Airflow](https://img.shields.io/badge/-Apache%20Airflow%202.6-017CEE?logo=apacheairflow&logoColor=white) | Scheduling, retries, task graph, connections |
| Executor | CeleryExecutor + Redis | Distributed task execution for local stack |
| Metadata DB | ![PostgreSQL](https://img.shields.io/badge/-PostgreSQL%2013-4169E1?logo=postgresql&logoColor=white) | Airflow metastore |
| Data Lake | ![S3](https://img.shields.io/badge/-Amazon%20S3-569A31?logo=amazons3&logoColor=white) | Source JSON event & song files |
| Warehouse | ![Redshift](https://img.shields.io/badge/-Amazon%20Redshift-FF9900?logo=amazon-aws&logoColor=white) | Staging + star schema analytics store |
| Auth / Access | AWS IAM credentials | S3 read + Redshift connectivity via Airflow connections |
| Packaging | ![Docker](https://img.shields.io/badge/-Docker%20Compose-2496ED?logo=docker&logoColor=white) | Local Airflow webserver, scheduler, worker, triggerer |
| Config | `python-dotenv` + `.env` | Environment variables for ports, AWS, and Redshift |

<details>
<summary><strong>What is intentionally not claimed</strong></summary>

This repository does **not** currently use AWS Glue, Apache Spark, dbt, Terraform, or GitHub Actions. Those appear under [Future Improvements](#future-improvements) as realistic next steps — not as implemented components.

</details>

---

## Data Model

The warehouse follows a classic **star schema**: one central fact table surrounded by denormalized dimensions. This pattern is chosen for music streaming analytics because:

1. **Songplays are the grain of business questions** — “who listened to what, when, and where”
2. **Dimensions change slowly** relative to event volume
3. **BI tools and SQL analysts** join efficiently from a single fact out to descriptive attributes
4. **Quality checks** can target null keys and expected entity counts per dimension

```mermaid
erDiagram
    FACT_SONGPLAYS ||--o{ DIM_USERS : "userid"
    FACT_SONGPLAYS ||--o{ DIM_SONGS : "songid"
    FACT_SONGPLAYS ||--o{ DIM_ARTISTS : "artistid"
    FACT_SONGPLAYS ||--o{ DIM_TIME : "start_time"

    FACT_SONGPLAYS {
        varchar playid PK
        timestamp start_time
        int userid
        varchar level
        varchar songid
        varchar artistid
        int sessionid
        varchar location
        varchar user_agent
    }

    DIM_USERS {
        int userid PK
        varchar first_name
        varchar last_name
        varchar gender
        varchar level
    }

    DIM_SONGS {
        varchar songid PK
        varchar title
        varchar artistid
        int year
        numeric duration
    }

    DIM_ARTISTS {
        varchar artistid PK
        varchar name
        varchar location
        numeric latitude
        numeric longitude
    }

    DIM_TIME {
        timestamp start_time PK
        int hour
        int day
        int week
        varchar month
        int year
        varchar weekday
    }
```

### Fact Table

| Table | Grain | Description |
|---|---|---|
| `fact_songplays_table` | One row per `NextSong` play event | Built by joining staged events to song metadata on title, artist, and duration; surrogate `songplay_id` derived via `md5(sessionid \|\| start_time)` |

### Dimension Tables

| Table | Source | Description |
|---|---|---|
| `dim_users_table` | Staging events | Distinct listeners and subscription `level` |
| `dim_songs_table` | Staging songs | Track catalog attributes |
| `dim_artists_table` | Staging songs | Artist identity and geo attributes |
| `dim_time_table` | Fact songplays | Calendar breakdown (hour, day, week, month, year, weekday) for time-series analysis |

### Staging Tables

| Table | Purpose |
|---|---|
| `staging_events` | Landing zone for application JSON logs (`DISTSTYLE EVEN`) |
| `staging_songs` | Landing zone for song catalog JSON (`DISTSTYLE EVEN`) |

> DDL for the logical warehouse schema also lives in [`create_tables.sql`](create_tables.sql). Runtime loads create analytics tables via operator-driven `CREATE TABLE … AS` patterns (`fact_*` / `dim_*` naming).

---

## Pipeline Workflow

The DAG (`final_project`) runs on an **hourly schedule** (`0 * * * *`) with parallel staging, a fact load bottleneck, fan-out dimension loads, and a terminal quality gate.

```mermaid
flowchart LR
    A[Begin execution] --> B[Stage events<br/>S3 → Redshift]
    A --> C[Stage songs<br/>S3 → Redshift]
    B --> D[Load songplays fact]
    C --> D
    D --> E[Load users dim]
    D --> F[Load songs dim]
    D --> G[Load artists dim]
    D --> H[Load time dim]
    E --> I[Data quality checks]
    F --> I
    G --> I
    H --> I
    I --> J[Stop execution]
```

### Stage-by-stage walkthrough

| Stage | Operator | What happens |
|---|---|---|
| **1. Begin** | `DummyOperator` | Marks DAG start |
| **2. Stage Events** | `StageToRedshiftOperator` | Drops/recreates `staging_events`, `COPY` from `s3://{bucket}/log-data` using a JSONPaths file |
| **3. Stage Songs** | `StageToRedshiftOperator` | Drops/recreates `staging_songs`, `COPY` from `s3://{bucket}/song-data` with `FORMAT AS JSON 'auto'` |
| **4. Load Fact** | `LoadFactOperator` | Builds `fact_songplays_table` from `NextSong` events left-joined to songs |
| **5. Load Dimensions** | `LoadDimensionOperator` × 4 | Rebuilds user, song, artist, and time dimensions (default truncate-insert / delete-load) |
| **6. Quality Gate** | `DataQualityOperator` | Runs SQL assertions (null checks + expected counts); fails the task on mismatch |
| **7. Stop** | `DummyOperator` | Marks successful completion |

### Source datasets

| Dataset | Format | Partitioning | Notes |
|---|---|---|---|
| Event logs | JSON | `year/month` path layout | Simulated streaming app activity |
| Song metadata | JSON | Track-ID prefix paths | Subset of the [Million Song Dataset](http://millionsongdataset.com/) |
| Log JSONPaths | JSON | Single file | Guides Redshift JSON parsing for event columns |

---

## Features

Production-oriented capabilities implemented in this codebase:

| Capability | Implementation |
|---|---|
| **Reusable operators** | Four custom Airflow operators for stage, fact, dimension, and quality — parameterized for connection IDs, tables, and SQL |
| **Bulk cloud ingest** | Redshift `COPY` from S3 for high-throughput JSON loads |
| **Parallel staging** | Events and songs stage concurrently before the fact join |
| **Dimension load modes** | `LoadDimensionOperator` supports delete-load (default) and append-only |
| **Backfill-ready S3 keys** | Stage operator renders `s3_key` with Airflow execution context for time-partitioned paths |
| **Data validation** | Configurable SQL test cases with expected results; task fails if any check fails |
| **Logging** | Structured Airflow task logs for credential lookup, `COPY`, table rebuilds, and quality outcomes |
| **Error handling & retries** | `retries=3`, `retry_delay=5 minutes`, `depends_on_past=False`, `email_on_retry=False` |
| **Idempotent re-runs** | Staging and analytical tables are dropped/recreated (or delete-loaded), so DAG re-execution produces a clean snapshot |
| **Automation** | Hourly schedule with catchup disabled for controlled local/cloud runs |
| **Secrets via Airflow connections** | AWS and Redshift credentials stored as Airflow connections; S3 bucket as an Airflow Variable |
| **Containerized local platform** | Docker Compose stack: webserver, scheduler, Celery worker, triggerer, Postgres, Redis |

<details>
<summary><strong>Data quality checks currently configured</strong></summary>

| Check | Expectation |
|---|---|
| Null `user_id` in `dim_users_table` | `0` |
| User row count | `104` |
| Null `user_id` in `fact_songplays_table` | `0` |
| Null `artist_id` in `dim_artists_table` | `0` |
| Artist row count | `21754` |

</details>

---

## Performance Considerations

| Technique | How it is applied |
|---|---|
| **Parallel processing** | Independent staging tasks run in parallel; dimension loads fan out after the fact table is ready |
| **Redshift `COPY`** | Bulk ingest from S3 — preferred over row-by-row inserts for warehouse loads |
| **EVEN distribution on staging** | `DISTSTYLE EVEN` on staging tables spreads temporary load work evenly across slices |
| **Source partitioning awareness** | Log data is organized by year/month; song data by track-ID prefixes — stage keys can be templated for narrower reads during backfills |
| **Star schema query shape** | Fact + dimension design reduces wide JSON scans for common analytical questions |
| **Celery workers** | Local Compose stack uses CeleryExecutor so tasks can execute across worker processes |

### Optimization opportunities (not yet hardcoded in runtime CTAS tables)

For larger production datasets, the next performance pass would typically add:

- **Distribution keys** on high-cardinality join columns (e.g., `userid`, `songid`) for the fact table
- **Sort keys** on `start_time` to accelerate time-range filters and merges
- **Selective incremental loads** using execution-date-scoped S3 prefixes instead of full-prefix copies every run

---

## Running Locally

### Prerequisites

- Docker Desktop (or Docker Engine + Compose)
- An AWS account with:
  - IAM user/keys with S3 read access and Redshift access
  - An Amazon Redshift (Serverless or provisioned) endpoint
  - An S3 bucket containing `log-data/`, `song-data/`, and `log_json_path.json`
- Recommended resources for the Compose stack: **≥ 4 GB RAM**, **≥ 2 CPUs**

### 1. Clone and configure environment

```bash
git clone https://github.com/Dna072/airflow-pipelines.git
cd airflow-pipelines
cp env.template .env
```

Fill in `.env` with your AWS keys, Redshift host/login/password, and S3 bucket name.

### 2. Prepare source data in S3

Place (or copy) the event logs, song metadata, and JSONPaths file into your bucket:

```text
s3://<your-bucket>/log-data/
s3://<your-bucket>/song-data/
s3://<your-bucket>/log_json_path.json
```

> Prefer colocating the bucket in the **same AWS region** as Redshift to reduce transfer cost and latency.

### 3. Start the Airflow stack

```bash
docker-compose --env-file .env up -d
```

Open the UI: [http://localhost:8080](http://localhost:8080)  
Default credentials: `airflow` / `airflow`

### 4. Configure Airflow connections & variables

Copy the template and set your URIs / bucket:

```bash
cp set_connections_and_variables.template set_connections_and_variables.sh
# edit aws_credentials URI, redshift URI, and s3_bucket
docker compose exec --user airflow airflow-webserver sh set_connections_and_variables.sh
```

Alternatively, configure via **Admin → Connections / Variables** in the UI:

| Conn / Variable | Purpose |
|---|---|
| `aws_credentials` | AWS access for S3 `COPY` |
| `redshift` | Warehouse connectivity |
| `s3_bucket` | Source bucket name |

### 5. Ensure Redshift is available and run the DAG

1. Start/resume your Redshift workgroup or cluster
2. Unpause and trigger the `final_project` DAG
3. Confirm all tasks succeed through the quality gate

### Optional: Flower (Celery monitoring)

```bash
docker-compose --env-file .env --profile flower up -d
```

Flower UI: [http://localhost:5555](http://localhost:5555)

---

## Future Improvements

Realistic production hardening paths for this codebase:

| Area | Improvement |
|---|---|
| **CI/CD** | GitHub Actions for linting, DAG parse checks, and image builds on every PR |
| **Infrastructure as Code** | Terraform/CDK for Redshift, S3, IAM roles, and networking |
| **Transformation layer** | Adopt dbt for versioned models, docs, and lineage on top of staging tables |
| **Data quality** | Expand beyond row-count asserts with Great Expectations or custom anomaly detection |
| **Observability** | Metrics + alerts (task SLA misses, COPY failures); OpenLineage for end-to-end lineage |
| **Data contracts** | Explicit schemas between producers (app logs / catalog) and the warehouse |
| **Security** | Replace long-lived access keys with IAM roles / temporary credentials; secret backends (AWS Secrets Manager) |
| **Incremental loading** | Execution-date-scoped S3 prefixes + append/merge patterns for facts at scale |
| **Warehouse tuning** | Explicit `DISTKEY` / `SORTKEY` strategy on fact and large dimensions |
| **Testing** | Unit tests for operators; integration tests against a disposable Redshift/local Postgres double |

---

## Lessons Learned

| Decision | Tradeoff |
|---|---|
| **Custom operators over inline PythonOperators** | More upfront structure; much better reuse, testing surface, and DAG readability |
| **Star schema over wide staging tables for analytics** | Extra transform step; dramatically clearer BI queries and dimensional quality checks |
| **Delete-load dimensions by default** | Simple idempotency for moderate volumes; append/SCD patterns needed as dimensions grow |
| **Fact rebuilt via CTAS each run** | Clean snapshots and easy local demos; not ideal for very large historical facts without incremental design |
| **Airflow connections for credentials** | Convenient for local Compose; production should prefer IAM roles and a secrets backend |
| **EVEN distribution on staging** | Fair for temporary tables; analytical tables need join-aware distribution at scale |
| **SQL assertion quality checks** | Fast feedback and clear failure modes; complements (does not replace) statistical or schema-contract testing |
| **CeleryExecutor locally** | Closer to production Airflow topology; heavier than LocalExecutor for laptop demos |

The core engineering lesson: **orchestration quality matters as much as SQL quality**. Retries, explicit dependencies, reusable operators, and a hard quality gate turn a script into a pipeline teams can operate.

---

## Repository Structure

```text
airflow-pipelines/
├── assets/                              # UI & DAG graph screenshots
│   ├── final_project_dag_graph1.png
│   ├── final_project_dag_graph2.png
│   └── login.png
├── dags/
│   └── final_project.py                 # Main ETL DAG (hourly)
├── plugins/
│   ├── helpers/
│   │   ├── __init__.py
│   │   └── sql_queries.py               # Staging DDL, inserts, quality cases
│   └── operators/
│       ├── __init__.py
│       ├── stage_redshift.py            # S3 → Redshift COPY
│       ├── load_fact.py                 # Fact table CTAS load
│       ├── load_dimension.py            # Dimension delete-load / append
│       └── data_quality.py              # SQL assertion runner
├── create_tables.sql                    # Reference warehouse DDL
├── docker-compose.yaml                  # Airflow + Postgres + Redis stack
├── Dockerfile                           # Extended Airflow image
├── env.template                         # Environment variable template
├── set_connections_and_variables.template
├── requirements.txt                     # python-dotenv
├── LICENSE.md
└── README.md
```

<details>
<summary><strong>Legacy / reference tree</strong></summary>

`airflow1/` contains an earlier example DAG layout retained for reference. The active pipeline lives under `dags/` and `plugins/`.

</details>

---

## Screenshots

### Airflow UI Login

![Airflow Web Server login](assets/login.png)

### DAG Graph — Task Dependencies

![Working DAG with correct task dependencies](assets/final_project_dag_graph2.png)

### DAG Graph — Execution View

![DAG graph execution view](assets/final_project_dag_graph1.png)

---

## Why This Project Matters

This repository demonstrates senior-level data engineering skills that transfer directly to production platforms:

| Skill | Evidence in this repo |
|---|---|
| **Pipeline orchestration** | Airflow DAG with clear dependencies, retries, and hourly automation |
| **Cloud data movement** | S3 → Redshift `COPY` with JSON and JSONPaths support |
| **Dimensional modeling** | Star schema with fact songplays and four dimensions |
| **Operator design** | Reusable, parameterized custom operators instead of one-off scripts |
| **Data quality as a gate** | SQL tests that fail the DAG when expectations are violated |
| **Local platform engineering** | Docker Compose with CeleryExecutor, Postgres metastore, and Redis |
| **Operational thinking** | Idempotent reloads, logging, connection/variable separation, backfill-aware keys |
| **Honest roadmap** | Clear separation between what is built today and what productionization still requires |

---

<p align="center">
  <sub>Built as an open-source portfolio project for cloud data warehouse engineering.</sub>
</p>
