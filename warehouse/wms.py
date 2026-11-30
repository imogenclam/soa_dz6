import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from fastapi import Body, FastAPI, HTTPException, Query

from warehouse.codec import BROKERS, TOPIC, WAREHOUSE_KEY, BadRecord, Codec, producer, publish


@asynccontextmanager
async def lifespan(app):
    app.state.codec = Codec.from_registry()
    app.state.writer = producer()
    app.state.admin = AdminClient({"bootstrap.servers": BROKERS})
    yield
    app.state.writer.flush(5)


app = FastAPI(title="Smart Warehouse · WMS", lifespan=lifespan)
log = logging.getLogger("uvicorn.error")

EXAMPLES = {
    "receipt": {"summary": "Приёмка в зоне A", "value": {
        "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-001", "zone_id": "A",
        "quantity": 100, "supplier_id": "SUP-001"}},
    "move": {"summary": "Перемещение 20 единиц", "value": {
        "event_type": "PRODUCT_MOVED", "product_id": "SKU-001", "from_zone": "A", "to_zone": "B", "quantity": 20}},
    "order": {"summary": "Заказ на 15 единиц", "value": {
        "event_type": "ORDER_CREATED", "order_id": "ORDER-001",
        "items": [{"product_id": "SKU-001", "zone_id": "A", "quantity": 15}]}},
}


@app.post("/events", status_code=202)
def send_event(payload: dict = Body(..., openapi_examples=EXAMPLES), version: int = Query(2, ge=1, le=2)):
    event = dict(payload)
    event.setdefault("event_id", str(uuid4()))
    event.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    try:
        raw = app.state.codec.encode(event, version)
    except BadRecord as exc:
        raise HTTPException(422, str(exc)) from exc
    try:
        position = publish(app.state.writer, TOPIC, WAREHOUSE_KEY, raw)
    except (KafkaException, TimeoutError, BufferError) as exc:
        raise HTTPException(503, "Kafka не подтвердила событие") from exc
    log.info("published event_id=%s event_type=%s partition=%d offset=%d",
             event["event_id"], event["event_type"], position["partition"], position["offset"])
    return {"event_id": event["event_id"], "schema_version": version, "topic": TOPIC, **position}


@app.get("/health")
def health():
    try:
        meta = app.state.admin.list_topics(TOPIC, timeout=2).topics[TOPIC]
        if meta.error or not meta.partitions:
            raise RuntimeError("Нет метаданных топика")
    except (KafkaException, RuntimeError, KeyError) as exc:
        raise HTTPException(503, "Kafka недоступна") from exc
    return {"status": "ok"}
