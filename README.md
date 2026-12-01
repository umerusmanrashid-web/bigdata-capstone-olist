# Big Data & Cloud-based AI Systems – Capstone Portfolio
**Olist e-commerce: from relational analysis to big-data processing, orchestration and streaming**

This repository holds my final portfolio for the module. **Start with [`docs/Portfolio_Report.pdf`](docs/Portfolio_Report.pdf)**: one consolidated report that maps every requirement in the brief to its evidence. One business theme runs through all of it: **delivery performance and its effect on customers.** Each task uses a different tool for the part of the problem it fits best.

| Task | Tool(s) | What it shows | Main deliverable |
|---|---|---|---|
| 1A SQL | PostgreSQL 16 | 4 analytical queries (JOINs, CTE, subqueries, LAG, RANK, running totals) + index optimisation with `EXPLAIN ANALYZE` | [`task1_sql_nosql/Task1_SQL_Analysis.ipynb`](task1_sql_nosql/Task1_SQL_Analysis.ipynb) |
| 1B NoSQL | MongoDB | Document design brief for the Lab 1B product-events scenario | [`task1_sql_nosql/NoSQL_Design_Brief.pdf`](task1_sql_nosql/NoSQL_Design_Brief.pdf) |
| 2 Big data | PySpark 3.5 | Cleaning 1,000,163 geolocation rows + 6 related tables, 4 KPIs, partition pruning, Spark UI/DAG | [`task2_pyspark/Task2_PySpark_Olist.ipynb`](task2_pyspark/Task2_PySpark_Olist.ipynb) |
| 3A Containers | Docker Compose | 6 services: PostgreSQL, MongoDB, Spark/Jupyter, Airflow, Kafka, Kafdrop | [`docker-compose.yml`](docker-compose.yml) |
| 3B Orchestration | Apache Airflow 2.10 | Extract → Transform → Load → Validate DAG into PostgreSQL | [`task3_pipeline/airflow/dags/olist_delivery_etl.py`](task3_pipeline/airflow/dags/olist_delivery_etl.py) |
| 3C Streaming | Apache Kafka 3.8 + Kafdrop | Python producer/consumer with filtering and per-state counting | [`task3_pipeline/kafka/`](task3_pipeline/kafka/) |
| Cross-cutting | – | Cloud cost, sustainability, GDPR/LGPD, encryption/logging, lock-in | [`docs/Sustainability_GDPR_Reflection.pdf`](docs/Sustainability_GDPR_Reflection.pdf) |

## Architecture

![Architecture](docs/architecture.png)


```mermaid
flowchart LR
    subgraph Sources
        CSV[(Olist public CSVs<br/>9 files · 1.45M records)]
        SEED[(Week 1 seed<br/>500k orders · 1M items)]
    end
    subgraph Docker["Docker Compose (one network)"]
        PG[(PostgreSQL 16<br/>ecommerce_lab · olist_dw · airflow)]
        MDB[(MongoDB 7<br/>Lab 1B events)]
        SPK[Spark 3.5 + JupyterLab<br/>local executors]
        AF[Airflow 2.10<br/>scheduler + webserver]
        KF[[Kafka 3.8 KRaft<br/>topic: olist-order-events]]
        KD[Kafdrop UI]
    end
    SEED --> PG
    PG -- "Task 1A SQL + EXPLAIN" --> NB1[SQL notebook]
    MDB -. "Task 1B design" .-> NB1
    CSV -- "Task 2 batch" --> SPK --> PQ[(Parquet<br/>partitioned by state)]
    CSV -- "Task 3B E→T→L" --> AF --> PG
    CSV -- "producer.py" --> KF -- "consumer.py<br/>filter + count" --> ALERT[Late-delivery alerts<br/>per-state counts]
    KF --- KD
```

**How the parts fit together.** PostgreSQL is the system of record for structured, transactional data. Spark handles the large batch workload (1M+ rows, heavy joins and aggregations) and writes columnar Parquet. Airflow turns a repeatable batch job into a scheduled, monitored pipeline that loads a reporting table back into PostgreSQL. Kafka covers the case where the same delivery events arrive continuously and need an immediate response (late-delivery alerts) rather than a nightly report. Docker Compose makes the whole stack reproducible on any machine with a single command.

## Repository layout
```
├── docker-compose.yml            # all services (Task 3A)
├── .env.example                  # copy to .env – real .env is git-ignored
├── requirements.txt              # host-side Python packages
├── data/olist/                   # Olist CSVs (CC BY-NC-SA 4.0)
├── task1_sql_nosql/
│   ├── Task1_SQL_Analysis.ipynb  # executed notebook with outputs
│   ├── sql/                      # the four queries as .sql files
│   └── NoSQL_Design_Brief.pdf/.md
├── task2_pyspark/
│   ├── Task2_PySpark_Olist.ipynb # executed notebook with outputs
│   ├── capture_spark_ui.py       # saves Spark UI screenshots from the live session
│   ├── Dockerfile                # Week 2 Spark + JupyterLab image
│   └── evidence/                 # Spark UI jobs / DAG / SQL plan, KPI charts
├── task3_pipeline/
│   ├── airflow/dags/             # olist_delivery_etl.py + olist_etl_lib.py
│   ├── kafka/                    # producer.py, consumer.py
│   ├── postgres-init/            # Week 1 seed + database creation
│   └── evidence/                 # docker compose ps, Airflow and Kafdrop screenshots, CLI logs
├── scripts/capture_ui_evidence.py
├── docs/                         # reflection, architecture image
└── .github/workflows/portfolio-evidence.yml
```

## Setup
**Relation to the lab environments.** `docker-compose.yml` combines the module's provided environments into one project. It keeps the Week 1 PostgreSQL service (with the Lab 1A seed) and the MongoDB service, plus the Week 2 Spark/JupyterLab image (`task2_pyspark/Dockerfile`, same host port 8889). It then adds the Airflow, Kafka and Kafdrop services used in Weeks 3–4. Week 3 reused the Week 2 project, so it needed no new services.

**Requirements:** Docker Desktop (Compose v2) with at least 8 GB RAM allocated, Python 3.10+ and Git. Java is only needed if you run the Spark notebook outside Docker.

```bash
git clone <this-repo-url> && cd bigdata-capstone-olist
cp .env.example .env                      # then change the two passwords
docker compose up -d --build --wait       # first start: ~5–10 min (images + 1.5M-row seed)
docker compose ps                         # all services should be "running"/"healthy"
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
set -a && source .env && set +a           # exports PGPASSWORD etc. (PowerShell: set them manually)
```

| Service | URL / port | Login |
|---|---|---|
| PostgreSQL | `localhost:5432` (dbs `ecommerce_lab`, `olist_dw`, `airflow`) | `lab_user` / value in `.env` |
| MongoDB | `localhost:27017` | none (local only) |
| JupyterLab (Spark) | http://localhost:8889 – token via `docker compose exec spark-notebook jupyter server list` | token |
| Spark UI | http://localhost:4040 (while a Spark session runs) | – |
| Airflow | http://localhost:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| Kafdrop | http://localhost:9000 | – |

All ports are bound to `127.0.0.1`, so nothing is exposed to the network.

## Execution order
1. **Task 1A – SQL:** open `task1_sql_nosql/Task1_SQL_Analysis.ipynb` → *Restart & Run All* (needs `PGPASSWORD` in the environment). Expected: the four query outputs, then before/after `EXPLAIN ANALYZE` plans. Q4 changes from *Parallel Seq Scan* to *Bitmap Index Scan* and runs over 90% faster.
2. **Task 1B – NoSQL:** read `NoSQL_Design_Brief.pdf` (design only; uses the Week 1 Lab 1B MongoDB data).
3. **Task 2 – PySpark:** run `task2_pyspark/Task2_PySpark_Olist.ipynb`, either in JupyterLab at :8889 (Docker) or on the host with `jupyter lab`. Expected runtime is 3–6 minutes. Outputs: cleaning statistics, 4 KPI tables, 2 charts, partition-pruning timings and plans, Spark UI screenshots, and curated data in `task2_pyspark/output/`.
4. **Task 3B – Airflow:** in the UI, unpause `olist_delivery_etl` and trigger it, or from the CLI:
   ```bash
   docker compose exec airflow airflow dags unpause olist_delivery_etl
   docker compose exec airflow airflow dags trigger olist_delivery_etl
   docker compose exec postgres psql -U lab_user -d olist_dw -c "SELECT COUNT(*), SUM(orders) FROM delivery_kpi_daily_state;"
   ```
   Expected: all four tasks green, and 10,608 rows covering 96,470 delivered orders loaded into `olist_dw.delivery_kpi_daily_state`.
5. **Task 3C – Kafka:** in two terminals:
   ```bash
   python task3_pipeline/kafka/producer.py --create-topic-only          # once
   python task3_pipeline/kafka/consumer.py --group delivery-monitor --idle 20   # terminal 1 (start first)
   python task3_pipeline/kafka/producer.py --limit 2000 --rate 200      # terminal 2
   ```
   Then open Kafdrop → topic `olist-order-events` to see 3 partitions, 2,000 messages and consumer group `delivery-monitor` with zero lag.
6. **Stop:** `docker compose stop` (data kept) or `docker compose down -v` (removes volumes).

### Automated reproduction (CI)
`.github/workflows/portfolio-evidence.yml` repeats steps 1–5 on a clean GitHub-hosted Ubuntu runner every time `main` changes. It generates random credentials, runs everything, saves screenshots with headless Chromium and commits the executed notebooks and evidence back to the repo. The timestamp and commit of the latest evidence run are in `EVIDENCE_RUN.txt`.

## Data sources
- **Olist Brazilian E-Commerce Public Dataset** (Olist, 2018): about 100k orders from 2016–2018 across 9 related CSVs. `olist_geolocation_dataset.csv` has 1,000,163 rows. Licence CC BY-NC-SA 4.0. Customer identifiers are already pseudonymised by Olist.
- **Week 1 `ecommerce_lab`**: synthetic data generated by the module's Lab 1A seed script (`task3_pipeline/postgres-init/01_ecommerce_lab_seed.sql`). It contains 10,000 customers, 500 products, 500,000 orders and 1,000,000 order items.
- **Week 1 Lab 1B MongoDB scenario**: 500 products and 10,000 synthetic user events (used for the design brief).

## Expected outputs (evidence index)
| Requirement | Where |
|---|---|
| SQL outputs + interpretations | Task 1 notebook, sections 2–5 |
| SQL optimisation evidence | Task 1 notebook, section 6 (plans, 3 timed runs each, comparison table) |
| NoSQL design brief | `task1_sql_nosql/NoSQL_Design_Brief.pdf` |
| Spark cleaning/transformations, KPIs | Task 2 notebook, sections 1–2 |
| Spark performance evidence | Task 2 notebook, section 3 |
| Spark UI / DAG screenshot | `task2_pyspark/evidence/spark_ui_*.png` (also embedded in notebook section 4) |
| Spark justification | Task 2 notebook, section 5 |
| Containers running | `task3_pipeline/evidence/docker_compose_ps.png` / `.txt` |
| Airflow successful run | `task3_pipeline/evidence/airflow_grid_success.png`, `airflow_graph_success.png`, `airflow_run_cli.txt` |
| Kafka producer / consumer output | `task3_pipeline/evidence/kafka_producer_output.*`, `kafka_consumer_output.*` |
| Kafdrop topic and messages | `task3_pipeline/evidence/kafdrop_*.png` |
| Sustainability & GDPR reflection | `docs/Sustainability_GDPR_Reflection.pdf` |

## Task 3 – short explanations
**Containerisation (3A).** Each service runs from a pinned image version (`postgres:16`, `apache/airflow:2.10.5`, `apache/kafka:3.8.0` and so on), and its configuration lives in one Compose file. Anyone with Docker therefore gets the same versions, ports, networks and start-up order (`depends_on` + health checks) on Windows, macOS, Linux or a CI runner. There are no "works on my machine" differences. Volumes keep data between restarts, and `docker compose down -v` returns to a clean state, which makes results reproducible. The CI workflow proves this by rebuilding everything from scratch.

**Airflow task sequence (3B).** `extract` reads the orders, reviews and customers CSVs, keeping only the needed columns, and validates their structure. `transform` keeps delivered orders with valid dates, computes delivery days and the late flag, keeps the latest review per order, and aggregates to one row per purchase date and state. `load` creates the target table if needed and replaces its contents in a single transaction, so re-running never duplicates rows. `validate` reconciles the loaded row, order and late-order totals with the transform output and fails the run if they differ. The dependencies are `extract >> transform >> load >> validate`, so nothing is published unless the previous step succeeded.

**Kafka processing (3C).** The consumer is started first and the producer second, so events are processed as they arrive. The producer replays the 2,000 most recent delivered orders as JSON events, keyed by customer state. That keeps each state's events in order within one partition. It uses `acks=all` with idempotence enabled. The consumer (group `delivery-monitor`) **filters** late deliveries (delivered after the promised date) and prints an alert for each, and **counts** events, late events and late rate per state. Auto-committed offsets give at-least-once processing.

## Security notes
No passwords, tokens or `.env` files are committed. Compose reads credentials from `.env` (git-ignored), notebooks read them from environment variables, and the Airflow connection is injected as `AIRFLOW_CONN_OLIST_DW`. CI creates random one-off passwords and masks them in its logs.

## References
Olist (2018) *Brazilian E-Commerce Public Dataset by Olist*. Kaggle. Available at: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce (Accessed: 1 December 2026).

Further references are listed at the end of each notebook and document.

## AI-use declaration
In line with the module's academic-integrity guidance, I declare that I used an AI assistant to help draft and debug parts of the code and documentation. I have reviewed, run and verified all the code, outputs and explanations, and I take responsibility for the submitted work.
