import json
import logging
import os
import time
import struct
import random
import uuid
from datetime import datetime, timezone
from collections import defaultdict
from pathlib import Path

from airflow.sdk import dag, task
from airflow.exceptions import AirflowException

from faker import Faker

from confluent_kafka import SerializingProducer, Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.serialization import (
    StringSerializer,
    SerializationContext,
    MessageField,
)
from confluent_kafka.admin import AdminClient, NewTopic

import pandas as pd
import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import duckdb

logger = logging.getLogger(__name__)


def get_env_int(name, default):
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    try:
        return int(raw_value)
    except ValueError as exc:
        raise AirflowException(
            f"Environment variable {name} must be an integer, got {raw_value!r}."
        ) from exc


# --- Shared Constants ---
KAFKA_BOOTSTRAP = os.getenv(
    "MEDALLION_KAFKA_BOOTSTRAP",
    "kafka-0.kafka-headless.kafka.svc.cluster.local:9092",
)
SCHEMA_REGISTRY_URL = os.getenv(
    "MEDALLION_SCHEMA_REGISTRY_URL",
    "http://schema-registry-internal.kafka.svc.cluster.local:8081",
)
TOPIC_NAME = os.getenv("MEDALLION_TOPIC_NAME", "web-traffic-airflow")
POSTGRES_CONN_ID = os.getenv("MEDALLION_POSTGRES_CONN_ID")
DATA_LAKE_ROOT = Path(
    os.getenv("MEDALLION_DATA_LAKE_ROOT", "/opt/airflow/data/datalake")
)
BRONZE_ROOT = Path(os.getenv("MEDALLION_BRONZE_ROOT", str(DATA_LAKE_ROOT / "bronze")))
SILVER_ROOT = Path(os.getenv("MEDALLION_SILVER_ROOT", str(DATA_LAKE_ROOT / "silver")))
GOLD_ROOT = Path(os.getenv("MEDALLION_GOLD_ROOT", str(DATA_LAKE_ROOT / "gold")))
BRONZE_DATASET_DIR = BRONZE_ROOT / TOPIC_NAME
SILVER_DATASET_DIR = SILVER_ROOT / TOPIC_NAME
GOLD_DATASET_DIR = GOLD_ROOT / TOPIC_NAME
DEFAULT_SCHEMA_PATH = BRONZE_ROOT / "_kafka-producer" / "web_traffic_v3.avsc"
PRODUCER_SCHEMA_PATH = Path(
    os.getenv("MEDALLION_SCHEMA_PATH", str(DEFAULT_SCHEMA_PATH))
)
CONSUMER_GROUP_ID = os.getenv(
    "MEDALLION_CONSUMER_GROUP_ID", "web-traffic-bronze-consumer-airflow"
)
MAX_BUFFER_SIZE = get_env_int("MEDALLION_MAX_BUFFER_SIZE", 50)
MAX_EMPTY_POLLS = get_env_int("MEDALLION_MAX_EMPTY_POLLS", 5)
CONSUME_TIMEOUT_SECONDS = get_env_int("MEDALLION_CONSUME_TIMEOUT_SECONDS", 300)

DEFAULT_EVENT_SCHEMA = {
    "type": "record",
    "name": "WebTrafficEvent",
    "namespace": "portfolio.medallion",
    "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "timestamp", "type": "long"},
        {"name": "user_id", "type": "string"},
        {"name": "session_id", "type": "string"},
        {"name": "ip_address", "type": "string"},
        {"name": "user_agent", "type": "string"},
        {"name": "method", "type": "string"},
        {"name": "path", "type": "string"},
        {"name": "status_code", "type": "int"},
        {"name": "response_time_ms", "type": "int"},
        {"name": "bytes_sent", "type": "int"},
        {"name": "referrer", "type": ["null", "string"], "default": None},
    ],
}

# --- Session Management Constants ---
USERS = 1000
SESSION_TIMEOUT = 30 * 60 * 1000
user_last_session = {}

HTTP_METHODS = ["GET", "POST", "PUT", "DELETE"]
METHOD_WEIGHTS = [0.75, 0.15, 0.05, 0.05]
PATHS = [
    "/",
    "/login",
    "/logout",
    "/products",
    "/products/42",
    "/cart",
    "/checkout",
    "/search",
]
PATH_WEIGHTS = [0.3, 0.05, 0.05, 0.2, 0.05, 0.1, 0.05, 0.2]
STATUS_CODES = [200, 201, 204, 400, 401, 403, 404, 500]
STATUS_WEIGHTS = [0.7, 0.05, 0.05, 0.05, 0.03, 0.02, 0.08, 0.02]
REFERRERS = [None, "https://google.com", "https://twitter.com", "https://reddit.com"]
REFERRER_WEIGHTS = [0.7, 0.15, 0.1, 0.05]

# --- Helper Functions ---


def weighted_choice(population, weights):
    return random.choices(population, weights=weights, k=1)[0]


def generate_event(fake):
    user_id = f"user_{random.randint(1, USERS)}"
    now_ms = int(time.time() * 1000)

    last_session = user_last_session.get(user_id)
    if last_session and now_ms - last_session["last_seen"] < SESSION_TIMEOUT:
        session_id = last_session["id"]
    else:
        session_id = f"sess_{uuid.uuid4().hex[:8]}"

    user_last_session[user_id] = {"id": session_id, "last_seen": now_ms}

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": now_ms,
        "user_id": user_id,
        "session_id": session_id,
        "ip_address": fake.ipv4(),
        "user_agent": fake.user_agent(),
        "method": weighted_choice(HTTP_METHODS, METHOD_WEIGHTS),
        "path": weighted_choice(PATHS, PATH_WEIGHTS),
        "status_code": weighted_choice(STATUS_CODES, STATUS_WEIGHTS),
        "response_time_ms": min(int(random.expovariate(1 / 300)) + 50, 2000),
        "bytes_sent": random.randint(200, 10000),
        "referrer": weighted_choice(REFERRERS, REFERRER_WEIGHTS),
    }


def load_event_schema():
    if PRODUCER_SCHEMA_PATH.exists():
        with open(PRODUCER_SCHEMA_PATH, "r", encoding="utf-8") as file_handle:
            return json.load(file_handle)

    logger.warning(
        "Schema file not found at %s. Falling back to the embedded demo schema.",
        PRODUCER_SCHEMA_PATH,
    )
    return DEFAULT_EVENT_SCHEMA


def get_kafka_tools(mode="produce"):
    schema_json = load_event_schema()

    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

    if mode == "produce":
        return AvroSerializer(
            sr_client, json.dumps(schema_json), to_dict=lambda obj, ctx: obj
        )
    else:
        return AvroDeserializer(sr_client), fastavro.parse_schema(schema_json)


def flush_buffer(messages_buffer, schema_dict, base_path, run_id):
    if not messages_buffer:
        return

    batches = defaultdict(list)

    for item in messages_buffer:
        dt = datetime.fromtimestamp(item["_ingest_timestamp"] / 1000.0)
        batches[dt.strftime("%Y-%m-%d")].append(item)

    for date_str, events_to_write in batches.items():
        dt_obj = datetime.strptime(date_str, "%Y-%m-%d")
        target_dir = (
            base_path
            / f"year={dt_obj.year}"
            / f"month={dt_obj.month:02d}"
            / f"day={dt_obj.day:02d}"
        )
        target_dir.mkdir(parents=True, exist_ok=True)
        filename = (
            target_dir / f"batch_{datetime.now().strftime('%H%M%S_%f')}_{run_id}.avro"
        )

        with open(filename, "wb") as out:
            fastavro.writer(out, schema_dict, events_to_write)
        logger.info("Saved %s records to %s", len(events_to_write), target_dir)


def validate_data(con, table_path, checks):
    """
    Runs a list of DQ checks.
    Each check is a tuple: (sql_query, failure_message)
    The query should return rows ONLY if there is a failure.
    """
    failures = []
    for query, message in checks:
        result = con.execute(query).fetchone()[0]
        if result > 0:
            failures.append(f"{message} (Count: {result})")

    if failures:
        raise AirflowException(f"❌ Data Quality Audit Failed:\n" + "\n".join(failures))
    logger.info("All data quality checks passed.")


def parquet_glob(path):
    return f"{path.as_posix()}/**/*.parquet"


# --- Tasks ---


@task()
def create_topic_task():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})

    if TOPIC_NAME not in admin.list_topics().topics:
        new_topic = NewTopic(TOPIC_NAME, num_partitions=1, replication_factor=1)
        admin.create_topics([new_topic])[TOPIC_NAME].result()
        logger.info("Created Kafka topic %s", TOPIC_NAME)
    else:
        logger.info("Kafka topic %s already exists", TOPIC_NAME)


@task()
def produce_fake_web_traffic_task(params=None):
    fake = Faker()
    params = params or {}

    # params is automatically injected by Airflow TaskFlow
    event_count = params.get("event_count", 100)
    rate_per_sec = params.get("rate_per_sec", 10)

    avro_serializer = get_kafka_tools(mode="produce")

    producer = SerializingProducer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": avro_serializer,
            "acks": "all",
        }
    )

    for index in range(event_count):
        event = generate_event(fake)
        producer.produce(topic=TOPIC_NAME, key=event["user_id"], value=event)

        if (index + 1) % 25 == 0 or (index + 1) == event_count:
            logger.info(
                "Produced %s/%s events to topic %s", index + 1, event_count, TOPIC_NAME
            )

        time.sleep(1 / rate_per_sec)

    producer.flush()
    logger.info("Finished producing %s events.", event_count)


@task()
def consume_web_traffic_to_bronze():
    avro_deserializer, fastavro_schema = get_kafka_tools(mode="consume")
    run_id = uuid.uuid4().hex[:8]
    data_output_path = BRONZE_DATASET_DIR

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": CONSUMER_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )

    consumer.subscribe([TOPIC_NAME])

    messages_buffer = []
    start_time = time.time()

    empty_polls = 0

    try:
        while (time.time() - start_time) < CONSUME_TIMEOUT_SECONDS:
            msg = consumer.poll(1.0)

            if msg is None:
                empty_polls += 1
                logger.info("Waiting for data... (%s/%s)", empty_polls, MAX_EMPTY_POLLS)
                if empty_polls >= MAX_EMPTY_POLLS:
                    logger.info("No more data detected. Ending bronze ingestion.")
                    break
                continue

            # Reset counter when we actually get data
            empty_polls = 0

            if msg.error():
                raise AirflowException(f"Kafka consumer error: {msg.error()}")
                continue

            try:
                raw_payload = msg.value()
                if len(raw_payload) < 5:
                    raise AirflowException(
                        "Received payload shorter than schema registry wire header."
                    )

                schema_id = struct.unpack(">I", raw_payload[1:5])[0]

                event = avro_deserializer(
                    raw_payload, SerializationContext(msg.topic(), MessageField.VALUE)
                )

                if event:
                    event.update(
                        {
                            "_kafka_topic": msg.topic(),
                            "_kafka_partition": msg.partition(),
                            "_kafka_offset": msg.offset(),
                            "_kafka_timestamp": msg.timestamp()[1],
                            "_schema_id": schema_id,
                            "_ingest_run_id": run_id,
                            "_ingest_timestamp": int(time.time() * 1000),
                        }
                    )
                    messages_buffer.append(event)
                    if len(messages_buffer) % 25 == 0:
                        logger.info(
                            "Buffered %s events for bronze write.", len(messages_buffer)
                        )

            except Exception as e:
                raise AirflowException(f"Error processing Kafka message: {e}") from e

            if len(messages_buffer) >= MAX_BUFFER_SIZE:
                flush_buffer(messages_buffer, fastavro_schema, data_output_path, run_id)
                consumer.commit(asynchronous=False)
                logger.info(
                    "Committed Kafka offsets after writing %s events to bronze.",
                    len(messages_buffer),
                )
                messages_buffer = []

        if messages_buffer:
            flush_buffer(messages_buffer, fastavro_schema, data_output_path, run_id)
            consumer.commit(asynchronous=False)
            logger.info(
                "Committed final Kafka offsets for %s events.", len(messages_buffer)
            )

    finally:
        consumer.close()


@task()
def bronze_to_silver_flat_partition():
    bronze_base = BRONZE_DATASET_DIR
    silver_base = SILVER_DATASET_DIR

    check_query = 'SELECT file_path FROM "web-traffic-airflow".processed_files'
    processed_set = set()
    pg_hook = None

    if POSTGRES_CONN_ID:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        raw_conn = None

        try:
            raw_conn = pg_hook.get_conn()
            processed_df = pd.read_sql(check_query, con=raw_conn)
            processed_set = set(processed_df["file_path"].tolist())
            logger.info(
                "Found %s already processed files in the catalog.", len(processed_set)
            )

        except Exception as e:
            if "does not exist" in str(e).lower():
                logger.warning("Catalog table not found. Starting fresh.")
            else:
                raise AirflowException(
                    f"Critical failure accessing catalog: {e}"
                ) from e
        finally:
            if raw_conn is not None:
                raw_conn.close()
    else:
        logger.info(
            "MEDALLION_POSTGRES_CONN_ID is not set; processing all bronze files without catalog deduplication."
        )

    all_avro_files = [str(f) for f in bronze_base.glob("**/*.avro")]
    files_to_process = [f for f in all_avro_files if f not in processed_set]

    if not files_to_process:
        logger.info("No new bronze files found.")
        return

    all_records = []
    file_counts = {}
    silver_run_ts = datetime.now(timezone.utc)
    silver_run_id = uuid.uuid4().hex[:8]

    for file_path in files_to_process:
        with open(file_path, "rb") as f:
            reader = fastavro.reader(f)
            records = [r for r in reader]

            file_counts[file_path] = len(records)
            all_records.extend(records)

    if all_records:
        df = pd.DataFrame(all_records)

        df["event_date"] = pd.to_datetime(df["timestamp"], unit="ms").dt.strftime(
            "%Y-%m-%d"
        )
        df["_silver_processed_timestamp"] = silver_run_ts
        df["_silver_run_id"] = silver_run_id

        table = pa.Table.from_pandas(df)
        pq.write_to_dataset(
            table,
            root_path=str(silver_base),
            partition_cols=["event_date"],
            basename_template=f"batch_{uuid.uuid4().hex[:6]}_{{i}}.parquet",
            existing_data_behavior="overwrite_or_ignore",
        )

        if pg_hook is not None:
            insert_query = """
                INSERT INTO "web-traffic-airflow".processed_files (file_path, processed_at, status, record_count) 
                VALUES (%s, NOW(), %s, %s)
            """

            for f_path, count in file_counts.items():
                pg_hook.run(
                    insert_query, parameters=(f_path, "PROMOTED_TO_SILVER", count)
                )
                logger.info("Cataloged %s with %s records", f_path, count)

        logger.info(
            "Promoted %s records from %s bronze files into the silver layer.",
            len(all_records),
            len(files_to_process),
        )

    return (
        f"Promoted {len(all_records)} total records from {len(files_to_process)} files."
    )


@task()
def data_quality_check_silver():
    silver_glob = parquet_glob(SILVER_DATASET_DIR)
    con = duckdb.connect()

    # Define your business rules here
    dq_rules = [
        # Rule 1: No empty user IDs
        (
            f"SELECT COUNT(*) FROM read_parquet('{silver_glob}') WHERE user_id IS NULL",
            "Detected NULL user_ids",
        ),
        # Rule 2: Realistic response times (must be > 0)
        (
            f"SELECT COUNT(*) FROM read_parquet('{silver_glob}') WHERE response_time_ms <= 0",
            "Detected non-positive response times",
        ),
        # Rule 3: No future-dated events (Zombies)
        (
            f"SELECT COUNT(*) FROM read_parquet('{silver_glob}') WHERE timestamp > (epoch(now()) * 1000)",
            "Detected future-dated event timestamps",
        ),
        # Rule 4: Volume check (expect at least 1 record)
        (
            f"SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END FROM read_parquet('{silver_glob}')",
            "Silver layer is completely empty",
        ),
    ]

    try:
        validate_data(con, silver_glob, dq_rules)
    finally:
        con.close()


@task()
def silver_to_gold_aggregations():
    silver_glob = parquet_glob(SILVER_DATASET_DIR)
    gold_dir = GOLD_DATASET_DIR / "daily_traffic_summary"
    gold_file = gold_dir / "daily_summary.parquet"

    gold_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()

    logger.info("Aggregating silver data from %s", silver_glob)

    try:
        con.execute(f"""
            COPY (
                SELECT 
                    event_date,
                    COUNT(*) as total_requests,
                    COUNT(*) FILTER (WHERE status_code >= 400) as error_count,
                    ROUND(COUNT(*) FILTER (WHERE status_code >= 400) * 100.0 / COUNT(*), 2) as error_rate_pct,
                    COUNT(DISTINCT user_id) as unique_visitors,
                    MAX(_silver_processed_timestamp) as last_updated_at
                FROM read_parquet('{silver_glob}', hive_partitioning = 1)
                GROUP BY event_date
                ORDER BY event_date DESC
            ) TO '{gold_file}' (FORMAT 'PARQUET')
        """)

        logger.info("Gold summary saved to %s", gold_file)

        df_preview = con.execute(f"SELECT * FROM read_parquet('{gold_file}')").df()
        logger.info("Gold table preview:\n%s", df_preview.to_string())

    except Exception as e:
        logger.warning(
            "Gold aggregation failed. This usually means there are no silver files yet: %s",
            e,
        )
        return "No data processed."
    finally:
        con.close()

    return f"Gold layer updated for {len(df_preview)} dates."


# --- DAG ---


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["medallion", "kafka"],
    params={"event_count": 100, "rate_per_sec": 10},
)
def medallion_data_pipeline():
    # 1. Instantiate
    setup = create_topic_task()
    produce = produce_fake_web_traffic_task()
    consume = consume_web_traffic_to_bronze()
    silver = bronze_to_silver_flat_partition()

    # These two will run at the same time
    gold = silver_to_gold_aggregations()
    dq_check = data_quality_check_silver()

    # 2. Define dependencies
    setup >> produce >> consume >> silver

    # The "Branching""" point
    silver >> [gold, dq_check]


medallion_data_pipeline()
