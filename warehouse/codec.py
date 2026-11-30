import io
import json
import logging
import os
import struct
import time
from pathlib import Path
from urllib.request import Request, urlopen

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from fastavro import parse_schema, schemaless_reader, schemaless_writer
from fastavro.validation import ValidationError, validate


BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
SUBJECT = TOPIC + "-value"
VERSIONS = (1, 2)
SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"
WAREHOUSE_KEY = b"warehouse"
log = logging.getLogger(__name__)


class BadRecord(ValueError):
    """A permanent error in one Kafka value."""


def registry(method, path, body=None):
    url = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/")
    request = Request(url + path, method=method,
                      data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urlopen(request, timeout=5) as response:
        return json.load(response)


class Codec:
    def __init__(self, versions):
        self.by_id = {}
        self.by_version = {}
        for version, record in versions.items():
            schema = json.loads(record["schema"])
            compiled = parse_schema(schema)
            self.by_id[record["id"]] = version, compiled
            self.by_version[version] = record["id"], compiled

    @classmethod
    def from_registry(cls):
        return cls({v: registry("GET", f"/subjects/{SUBJECT}/versions/{v}") for v in VERSIONS})

    def encode(self, event, version):
        schema_id, schema = self.by_version[version]
        allowed = {field["name"] for field in schema["fields"]}
        extra = event.keys() - allowed
        if extra:
            raise BadRecord(f"Неизвестные поля V{version}: {', '.join(sorted(extra))}")
        buf = io.BytesIO()
        buf.write(struct.pack(">BI", 0, schema_id))
        try:
            validate(event, schema)
            schemaless_writer(buf, schema, event, strict_allow_default=True)
        except (ValidationError, ValueError, TypeError, KeyError, OverflowError) as exc:
            raise BadRecord(str(exc)) from exc
        return buf.getvalue()

    def decode(self, raw):
        if raw is None or len(raw) < 5 or raw[0] != 0:
            raise BadRecord("Некорректный заголовок Confluent Avro")
        schema_id = struct.unpack(">I", raw[1:5])[0]
        if schema_id not in self.by_id:
            raise BadRecord(f"Неизвестный ID схемы {schema_id} для {SUBJECT}")
        version, writer_schema = self.by_id[schema_id]
        payload = io.BytesIO(raw[5:])
        try:
            event = schemaless_reader(payload, writer_schema)
        except (ValueError, EOFError, IndexError, UnicodeError, OverflowError) as exc:
            raise BadRecord(f"Повреждённое Avro-событие: {exc}") from exc
        if payload.read(1):
            raise BadRecord("После Avro-события остались лишние байты")
        if version == 1:
            event["supplier_id"] = None
        return event


def producer():
    return Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True,
                     "acks": "all", "delivery.timeout.ms": 8000, "linger.ms": 1})


def publish(client, topic, key, payload):
    delivered = []

    def acknowledge(error, message):
        delivered.append((error, message))

    deadline = time.monotonic() + 10
    client.produce(topic, key=key, value=payload, on_delivery=acknowledge)
    while not delivered and time.monotonic() < deadline:
        client.poll(0.1)
    if not delivered:
        raise TimeoutError("Kafka не подтвердила публикацию")
    error, message = delivered[0]
    if error:
        raise KafkaException(error)
    return {"partition": message.partition(), "offset": message.offset()}


def bootstrap():
    admin = AdminClient({"bootstrap.servers": BROKERS})
    available = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)
                                     for name in (TOPIC, DLQ)], request_timeout=8)
    for name, future in available.items():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        metadata = admin.list_topics(name, timeout=5).topics[name]
        if metadata.error or len(metadata.partitions) != 1:
            raise RuntimeError(f"Топик {name} должен содержать одну партицию")

    path = f"/subjects/{SUBJECT}/versions"
    registry("PUT", f"/config/{SUBJECT}", {"compatibility": "BACKWARD"})
    for version in VERSIONS:
        body = {"schemaType": "AVRO", "schema": (SCHEMAS / f"warehouse-v{version}.avsc").read_text()}
        if version > 1:
            test = registry("POST", f"/compatibility/subjects/{SUBJECT}/versions/{version-1}", body)
            if not test["is_compatible"]:
                raise ValueError(f"Схема V{version} несовместима с V{version-1}")
        schema_id = registry("POST", path, body)["id"]
        version_id = registry("GET", f"{path}/{version}")["id"]
        if version_id != schema_id:
            raise ValueError(f"Версия {version} уже принадлежит другой схеме")
        log.info("schema subject=%s version=%d id=%d", SUBJECT, version, schema_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    for attempt in range(12):
        try:
            bootstrap()
            break
        except (KafkaException, OSError, RuntimeError) as exc:
            if attempt == 11:
                raise
            log.warning("Инициализация будет повторена: %s", exc)
            time.sleep(min(2 ** attempt, 5))
