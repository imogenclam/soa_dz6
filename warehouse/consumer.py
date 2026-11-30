import base64
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from threading import Event, Thread

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException
from prometheus_client import CollectorRegistry, Counter, Histogram

from warehouse.codec import BROKERS, DLQ, GROUP, TOPIC, BadRecord, Codec, producer, publish
from warehouse.domain import InvalidEvent
from warehouse.monitor import LagProbe, metrics_response
from warehouse.storage import StorageWriteError, Store


log = logging.getLogger("uvicorn.error")
registry = CollectorRegistry()
processed = Counter("events_processed_total", "Events applied to warehouse state", ["event_type"], registry=registry)
ignored = Counter("events_skipped_total", "Duplicates and stale events", ["reason"], registry=registry)
failed = Counter("events_dlq_total", "Events acknowledged by the DLQ broker", registry=registry)
write_errors = Counter("cassandra_write_errors_total", "Cassandra write failures", registry=registry)
duration = Histogram("event_processing_duration_seconds", "Processing time per delivery", registry=registry)


def handle(message, codec, store, dlq_writer):
    event = None
    partition, offset = message.partition(), message.offset()
    try:
        event = codec.decode(message.value())
        outcome = store.apply(event, partition, offset)
    except (BadRecord, InvalidEvent) as exc:
        raw = message.value()
        original = event if event is not None else {
            "encoding": "base64", "value": base64.b64encode(raw).decode() if raw is not None else None}
        report = {
            "original_event": original,
            "error_code": "INVALID_AVRO" if isinstance(exc, BadRecord) else "VALIDATION_ERROR",
            "error_reason": str(exc),
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {"topic": message.topic(), "partition": partition, "offset": offset},
        }
        key = f"{message.topic()}:{partition}:{offset}".encode()
        publish(dlq_writer, DLQ, key, json.dumps(report, ensure_ascii=False).encode())
        failed.inc()
        outcome = "dlq"
    except StorageWriteError:
        write_errors.inc()
        raise
    else:
        if outcome == "applied":
            processed.labels(event["event_type"]).inc()
        else:
            ignored.labels(outcome).inc()
    log.info("event_id=%s event_type=%s partition=%d offset=%d outcome=%s",
             (event or {}).get("event_id"), (event or {}).get("event_type"), partition, offset, outcome)
    return outcome


def process_and_commit(client, message, codec, store, dlq_writer):
    with duration.time():
        handle(message, codec, store, dlq_writer)
    offsets = client.commit(message=message, asynchronous=False)
    for part in offsets:
        if part.error:
            raise KafkaException(part.error)


class Worker:
    def __init__(self):
        self.stop = Event()
        self.assigned = Event()
        self.store = None
        self.admin = AdminClient({"bootstrap.servers": BROKERS, "allow.auto.create.topics": False})
        self.thread = Thread(target=self.run, name="warehouse-consumer", daemon=True)

    def run(self):
        pause = 1
        while not self.stop.is_set():
            client = None
            try:
                codec = Codec.from_registry()
                self.store = Store()
                writer = producer()
                client = Consumer({
                    "bootstrap.servers": BROKERS, "group.id": GROUP, "auto.offset.reset": "earliest",
                    "enable.auto.commit": False, "enable.auto.offset.store": False,
                    "allow.auto.create.topics": False, "session.timeout.ms": 10000,
                })
                client.subscribe([TOPIC], on_assign=lambda c, ps: self.assigned.set(),
                                 on_revoke=lambda c, ps: self.assigned.clear())
                while not self.stop.is_set():
                    msg = client.poll(0.5)
                    if msg is None:
                        continue
                    if msg.error():
                        raise KafkaException(msg.error())
                    process_and_commit(client, msg, codec, self.store, writer)
                    pause = 1
            except Exception:
                log.exception("Обработка прервана. Группа возобновится с подтверждённого offset")
            finally:
                self.assigned.clear()
                if client is not None:
                    client.close()
                if self.store is not None:
                    self.store.close()
                    self.store = None
            self.stop.wait(pause)
            pause = min(8, pause * 2)

    def health(self):
        store = self.store
        if not self.assigned.is_set() or store is None:
            return False
        try:
            info = self.admin.list_topics(TOPIC, timeout=2).topics[TOPIC]
            return not info.error and bool(info.partitions) and store.healthy()
        except (KafkaException, RuntimeError, KeyError):
            return False


@asynccontextmanager
async def lifespan(app):
    lag = LagProbe()
    app.state.metrics_with_lag = CollectorRegistry()
    app.state.metrics_with_lag.register(registry)
    app.state.metrics_with_lag.register(lag)
    worker = Worker()
    app.state.worker = worker
    worker.thread.start()
    yield
    worker.stop.set()
    worker.thread.join(timeout=15)
    lag.close()


app = FastAPI(title="Warehouse consumer", lifespan=lifespan)


@app.get("/metrics")
def metrics(include_lag: bool = True):
    return metrics_response(app.state.metrics_with_lag if include_lag else registry)


@app.get("/health")
def health():
    if not app.state.worker.health():
        raise HTTPException(503, "Consumer ожидает Kafka или кворум Cassandra")
    return {"status": "ok"}
