# airflow-dags

This repository contains example Apache Airflow DAGs for data engineering workflows. The main portfolio example is `medallion_data_pipeline.py`, which generates fake web traffic events, writes them to Kafka using Avro and Schema Registry, lands them in a Bronze layer, promotes them to Silver parquet files, and produces a Gold aggregate table with DuckDB.

## Portfolio Example: Medallion Pipeline

The `medallion_data_pipeline.py` DAG demonstrates a simple medallion architecture:

1. Generate fake web traffic events with `Faker`.
2. Publish events to Kafka with a schema-managed Avro payload.
3. Consume Kafka events into an Avro-based Bronze layer.
4. Promote Bronze files into partitioned Silver parquet files.
5. Run data quality checks against Silver.
6. Build a Gold daily traffic summary table.

The DAG is intentionally demo-sized, but it includes a few production-oriented patterns:

- Environment-driven configuration instead of hard-coded cluster-only paths.
- Manual Kafka offset commits after Bronze writes complete.
- Optional Postgres-backed file cataloging for Silver promotion.
- Embedded fallback Avro schema so the DAG remains runnable even without an external schema file.

### Kafka, Avro, and Schema Registry

This pipeline uses Kafka as the event transport layer, Avro as the event serialization format, and Schema Registry as the schema management layer that keeps producers and consumers aligned on the event contract. In practice, that means Kafka alone is not enough to run this DAG end to end: the producer writes Avro-encoded messages using the Confluent serializer, and the consumer relies on Schema Registry to resolve and decode those messages correctly.

### Configuration

The DAG can run in-cluster or against a local dev stack by overriding environment variables.

| Variable | Default | Purpose |
| --- | --- | --- |
| `MEDALLION_KAFKA_BOOTSTRAP` | `kafka-0.kafka-headless.kafka.svc.cluster.local:9092` | Kafka bootstrap server |
| `MEDALLION_SCHEMA_REGISTRY_URL` | `http://schema-registry-internal.kafka.svc.cluster.local:8081` | Schema Registry endpoint |
| `MEDALLION_TOPIC_NAME` | `web-traffic-airflow` | Kafka topic and dataset name |
| `MEDALLION_DATA_LAKE_ROOT` | `/opt/airflow/data/datalake` | Root path for Bronze, Silver, and Gold data |
| `MEDALLION_BRONZE_ROOT` | `${MEDALLION_DATA_LAKE_ROOT}/bronze` | Bronze layer root |
| `MEDALLION_SILVER_ROOT` | `${MEDALLION_DATA_LAKE_ROOT}/silver` | Silver layer root |
| `MEDALLION_GOLD_ROOT` | `${MEDALLION_DATA_LAKE_ROOT}/gold` | Gold layer root |
| `MEDALLION_SCHEMA_PATH` | `${MEDALLION_BRONZE_ROOT}/_kafka-producer/web_traffic_v3.avsc` | Optional external Avro schema file |
| `MEDALLION_POSTGRES_CONN_ID` | unset | Optional Airflow connection used for processed-file cataloging |
| `MEDALLION_CONSUMER_GROUP_ID` | `web-traffic-bronze-consumer-airflow` | Kafka consumer group |
| `MEDALLION_MAX_BUFFER_SIZE` | `50` | Bronze write batch size |
| `MEDALLION_MAX_EMPTY_POLLS` | `5` | Stop after this many empty polls |
| `MEDALLION_CONSUME_TIMEOUT_SECONDS` | `300` | Max consumer runtime per task |

If `MEDALLION_POSTGRES_CONN_ID` is not set, the DAG still runs. It skips the processed-file catalog and reprocesses all Bronze files on each Silver promotion run, which means repeated runs can duplicate downstream Silver and Gold results.

### Dependencies

Core libraries used by the medallion example:

- Apache Airflow 3
- confluent-kafka
- Faker
- fastavro
- pandas
- pyarrow
- duckdb

Optional dependency:

- `apache-airflow-providers-postgres` if you want Postgres-backed file cataloging in the Silver task

### Example Output

The following screenshots show the medallion pipeline producing visible state and final analytical output in a local Airflow deployment.

Postgres-backed processing catalog used for Bronze-to-Silver file tracking and idempotent promotion:

![Postgres-backed file processing state store](images/medallion_file_processing_state_store.jpg)

Gold-layer aggregation preview written by the `silver_to_gold_aggregations` task:

![Gold layer output example from Airflow task logs](images/medallion_gold_output_example.jpg)

### Running Notes

For a polished public example, this repo avoids embedding secrets or environment-specific credentials. Runtime integration details are expected to come from:

- Airflow connections
- environment variables
- Kubernetes manifests or local Docker Compose files outside the DAG source

If you run the DAG outside Kubernetes, you will usually want to override at least:

- `MEDALLION_KAFKA_BOOTSTRAP`
- `MEDALLION_SCHEMA_REGISTRY_URL`
- `MEDALLION_DATA_LAKE_ROOT`

## Portfolio Example: Airflow + Cosmos + dbt

The `analytics_dbt_cosmos_pipeline_v2.py` DAG demonstrates orchestrating a dbt project from Airflow using Cosmos.

This example highlights a different part of the data platform story than the medallion pipeline:

1. Render a dbt graph in Airflow with Cosmos using `dbt ls`.
2. Execute snapshots, staging models, dimensions, facts, and tests from a single Airflow DAG.
3. Use an Airflow connection to provide the warehouse credentials to the dbt profile mapping.
4. Show how dbt assets can be operationalized as part of an Airflow-managed workflow.

The dbt project orchestrated by this DAG is published separately here:

[dbt-scd2-analytics-pipeline](https://github.com/highfive52/dbt-scd2-analytics-pipeline)

That companion repository contains the dbt models, snapshots, and tests, while this repository shows the Airflow orchestration layer and Cosmos integration.

### Configuration

The Cosmos DAG also supports environment-driven runtime settings instead of hard-coded paths and connection metadata.

| Variable | Default | Purpose |
| --- | --- | --- |
| `ANALYTICS_DBT_BASE_DIR` | `/opt/airflow/data` | Base mounted storage path inside Airflow |
| `ANALYTICS_DBT_PROJECT_DIR` | `${ANALYTICS_DBT_BASE_DIR}/dbt_projects/analytics_dbt_scd2_airflow` | dbt project root |
| `ANALYTICS_DBT_PROFILE_NAME` | `default` | dbt profile name used by Cosmos |
| `ANALYTICS_DBT_TARGET_NAME` | `dev` | dbt target name |
| `ANALYTICS_DBT_SCHEMA` | `dwh_snapshots` | Target schema passed into the profile mapping |
| `ANALYTICS_DBT_CONN_ID` | `db_analytics_conn` | Airflow connection ID for the warehouse |
| `ANALYTICS_DBT_EMIT_DATASETS` | `false` | Enable Cosmos dataset emission only if you intentionally use Airflow asset scheduling |

### Example Output

The following screenshots show the Cosmos/dbt DAG running successfully in Airflow and executing both dbt run and dbt test tasks.

Airflow DAG summary showing recent successful runs and the task graph for the pipeline:

![Airflow UI summary for the Cosmos dbt DAG](images/dbt_airflow_example_summary.jpg)

Airflow task log from a dbt run task executed through Cosmos:

![Airflow task log for a dbt run step](images/dbt_airflow_example_run_log.jpg)

Airflow task log from a dbt test task executed through Cosmos:

![Airflow task log for a dbt test step](images/dbt_airflow_example_test_log.jpg)

### Local Windows Vs Cluster Runtime

This repo now keeps two dependency stories on purpose:

- [requirements.txt](requirements.txt) is the cluster-aligned runtime reference.
- [requirements-windows-local.txt](requirements-windows-local.txt) is the Windows-friendly local development base.
- [requirements-cosmos-bootstrap.txt](requirements-cosmos-bootstrap.txt) is the Cosmos import bootstrap used only for local Windows authoring.

Use the cluster-aligned file when you want to mirror the Airflow runtime as closely as possible. Use the Windows local pair when you want VS Code and Pylance to resolve imports on a Windows workstation without pulling in the failing OpenLineage build path.

### Local Windows Setup Note

The cluster-aligned [requirements.txt](requirements.txt) includes `astronomer-cosmos==1.13.0`, but a normal `pip install -r requirements.txt` can fail on Windows because Cosmos pulls in an OpenLineage dependency that tries to build native components locally.

For local Windows development in VS Code, use this two-step setup instead:

```powershell
python -m pip install -r requirements-windows-local.txt
python -m pip install --no-deps -r requirements-cosmos-bootstrap.txt
```

That is enough to make the Cosmos imports in the DAG resolve locally while keeping the cluster/runtime dependency file intact.

## Why This Repo Exists

The intent is to show practical orchestration and data movement patterns rather than a fully productionized platform. The DAG favors readability and portability so reviewers can understand the design quickly and reproduce the flow with minimal hidden context.
