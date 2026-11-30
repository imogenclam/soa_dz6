import logging
from contextlib import asynccontextmanager
from threading import Lock

from confluent_kafka import Consumer, KafkaException, TopicPartition
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from prometheus_client.core import GaugeMetricFamily

from warehouse.codec import BROKERS, GROUP, TOPIC


log = logging.getLogger("uvicorn.error")


class LagProbe:
    def __init__(self):
        # No subscription: this client reads the group's offsets without joining the group.
        self.client = Consumer({"bootstrap.servers": BROKERS, "group.id": GROUP,
                                "enable.auto.commit": False, "allow.auto.create.topics": False})
        self.lock = Lock()

    def snapshot(self):
        with self.lock:
            topic = self.client.list_topics(TOPIC, timeout=2).topics[TOPIC]
            if topic.error:
                raise KafkaException(topic.error)
            parts = [TopicPartition(TOPIC, p) for p in topic.partitions]
            if not parts:
                raise RuntimeError("Топик без партиций")
            result = {}
            for part in self.client.committed(parts, timeout=3):
                if part.error:
                    raise KafkaException(part.error)
                low, head = self.client.get_watermark_offsets(part, timeout=2, cached=False)
                committed = part.offset if part.offset >= 0 else low
                result[part.partition] = max(0, head - max(committed, low))
            return result

    def describe(self):
        yield GaugeMetricFamily("consumer_lag", "Uncommitted Kafka records", labels=["partition"])

    def collect(self):
        gauge = next(self.describe())
        try:
            for partition, value in self.snapshot().items():
                gauge.add_metric([str(partition)], value)
        except (KafkaException, RuntimeError, KeyError) as exc:
            log.warning("Не удалось получить lag: %s", exc)
        yield gauge

    def close(self):
        with self.lock:
            self.client.close()


def metrics_response(registry):
    return Response(content=generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST})


@asynccontextmanager
async def lifespan(app):
    app.state.lag = LagProbe()
    app.state.registry = CollectorRegistry()
    app.state.registry.register(app.state.lag)
    yield
    app.state.lag.close()


app = FastAPI(title="Warehouse lag exporter", lifespan=lifespan)


@app.get("/health")
def health():
    try:
        app.state.lag.snapshot()
    except (KafkaException, RuntimeError, KeyError) as exc:
        raise HTTPException(503, "Нет связи с Kafka") from exc
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return metrics_response(app.state.registry)
