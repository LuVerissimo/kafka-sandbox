import gc
import logging
import os
import uuid

from typing import List, Optional


import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from dotenv import load_dotenv

load_dotenv()


logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

# Configs
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("KAFKA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "telemetry-processor")
TOPIC = os.getenv("TOPIC_NORMALIZED", "satellite.telemetry.normalized")
DLQ_TOPIC = os.getenv("TOPIC_DLQ", "satellite.telemetry.dlq")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))
BASE_BACKOFF_MS = int(os.getenv("BASE_BACKOFF_MS", "100"))
MAX_BACKOFF_MS = int(os.getenv("MAX_BACKOFF_MS", "30000"))

PG_DSN = (
    f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
    f"port={os.getenv('POSTGRES_PORT', '5432')} "
    f"dbname={os.getenv('POSTGRES_DB', 'telemetry')} "
    f"user={os.getenv('POSTGRES_USER', 'slingshot')} "
    f"password={os.getenv('POSTGRES_PASSWORD', 'slingshot')}"
)


class TelemetryDBWriter:
    """Idempotent bulk writer to PostegreSQL."""

    def __init__(self, dsn: str):
        self.dsn = dsn
        self._conn = None

    def get_conn(self):
        if self._conn is None or self._conn.closed:
            self._conn = psycopg2.connect(self.dsn)
        return self._conn

    def close(self):
        if self._conn and not self._conn.closed:
            self._conn.closed()

    def bulk_insert(self, records: List[dict]):
        conn = self.get_conn()
        rows = [
            (
                record.get("event_id", str(uuid.uuid4())),
                record["satellite_id"],
                record["tenant_id"],
                record["timestamp_ms"],
                record.get("altitude_km"),
                record.get("velocity_kms"),
            )
            for record in records
        ]
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO telemetry_events
                    (event_id, satellite_id, tenant_id, timestamp_ms, altitude_km, velocity_kms, raw_payload)
                VALUES %s
                ON CONFLICT (event_id) DO NOTHING
                """,
                rows,
                template="(%s, %s, %s, %s, %s, %s, %s::jsonb)",
            )
        conn.commit()
        logger.info(f"Inserted {len(rows)} records (duplicates silently skipped)")


class TelemetryConsumer:
    """
    Prod kafka for telemetry

    Shows:
    - graceful shutdown
    - manual offset management (commit after successful DB write)
    - Avro deserialization via Confluent Schema Registry
    - DLQ routing for bad payloads
    - Expo backoff w/ fill jitter for transient DB fails
    - Idempotent bulk DB writes
    - Periodic GC to manager mem at scale
    """

    def __init__(self):
        sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
        self.deserializer = AvroDeserializer(sr_client)

        # Manual Commits only
        self.consumer = Consumer({})
        # DLQ Producer
        self.dlq_producer = Producer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "enable.idempotence": True,
                "acks": "all",
            }
        )

    def _deserialize(self, msg: Message) -> Optional[dict]:
        # Deserialize Avro payload via Schema Registry. Returns None on failure (routed to DLQ)
        try:
            ctx = SerializationContext(msg.topic(), MessageField.VALUE)
            return self.deserializer(msg.value(), ctx)
        except Exception as e:
            logger.error(
                f"Deserialization failed partition={msg.partition()} "
                f"offset={msg.offset()}: {e})"
            )
            return None

    def _process_batch(self, batch: List[Message]):
        """
        1. Deserialize each message via Schema Registry
        2. Route deserialization failures to DLQ immediately
        3. Bulk write valid records to DB w/retry
        4. Route write failures to DLQ
        5. Commit offsets only after confirmed write
        """

        valid_records = []

        for msg in batch:
            record = self._deserialize(msg)
            if record is None:
                self._send_to_dql(
                    msg,
                    reason="deserialization_failed",
                    error=Exception("Avro parse error"),
                )
            else:
                valid_records.append(record)
        if valid_records:
            success = self._write_with_retry(valid_records)
            if not success:
                for msg in batch:
                    self._send_to_dql(
                        msg,
                        reason="db_write_exhausted",
                        error=Exception("Max retries exceeded"),
                    )
                return
        self.consumer.commit(asynchronous=False)

        self._batch_count += 1
        if self._batch_count % 100 == 0:
            gc.collect()  # periodic GC to break circular reference cycles

        logger.info(
            f"Batch committed: total={len(batch)} "
            f"valid={len(valid_records)} "
            f"dlq'd={len(batch) - len(valid_records)}"
        )

    def run(self):

        self.consumer.subscribe([TOPIC])
        logger.info(f"Consumer started | topic={TOPIC} | group={CONSUMER_GROUP}")
