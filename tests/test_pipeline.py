import json
import os
import time
import unittest
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

from confluent_kafka import Consumer, TopicPartition

from warehouse.codec import BROKERS, DLQ, TOPIC, registry
from warehouse.monitor import LagProbe
from warehouse.storage import Store


WMS = os.getenv("WMS_URL", "http://wms:8000")


def http(url, payload=None):
    if payload is None:
        request = Request(url)
    else:
        request = Request(url, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=15) as response:
        return response.read()


def submit(kind, version=2, **fields):
    fields.setdefault("event_id", str(uuid4()))
    fields.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    return json.loads(http(f"{WMS}/events?version={version}", {"event_type": kind, **fields}))


def wait(reader, reason, timeout=40):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = reader()
        if last:
            return last
        time.sleep(0.2)
    raise AssertionError(f"Истекло ожидание: {reason}; последнее значение: {last!r}")


class Pipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = Store()
        cls.lag = LagProbe()

    @classmethod
    def tearDownClass(cls):
        cls.lag.close()
        cls.db.close()

    def setUp(self):
        self.sku = "SKU-" + uuid4().hex[:10]
        self.a, self.b = "ZONE-A", "ZONE-B"

    def committed(self, record):
        part = TopicPartition(TOPIC, record["partition"])
        def caught_up():
            offset = self.lag.client.committed([part], timeout=4)[0]
            return not offset.error and offset.offset > record["offset"]
        wait(caught_up, f"Kafka commit после offset {record['offset']}")

    def apply(self, kind, *, outcome="applied", version=2, **fields):
        record = submit(kind, version, **fields)
        self.committed(record)
        event = self.db.session.execute(
            "SELECT * FROM processed_events WHERE event_id=%s", (UUID(record["event_id"]),)).one()
        self.assertIsNotNone(event, record)
        self.assertEqual(event.outcome, outcome)
        return event

    def stock(self, zone, available, reserved):
        row = self.db.session.execute(
            "SELECT available_quantity,reserved_quantity FROM inventory_by_product_zone "
            "WHERE product_id=%s AND zone_id=%s", (self.sku, zone)).one()
        self.assertEqual(tuple(row), (available, reserved))
        print(f"{self.sku} / {zone}: available={available}, reserved={reserved}")

    def test_basic(self):
        base = {"product_id": self.sku, "zone_id": self.a}
        self.apply("PRODUCT_RECEIVED", quantity=100, **base)
        self.stock(self.a, 100, 0)
        self.apply("PRODUCT_RESERVED", quantity=30, **base)
        self.stock(self.a, 70, 30)
        self.apply("PRODUCT_MOVED", product_id=self.sku, from_zone=self.a, to_zone=self.b, quantity=20)
        self.stock(self.a, 50, 30)
        self.stock(self.b, 20, 0)
        self.apply("PRODUCT_SHIPPED", quantity=10, **base)
        self.stock(self.a, 40, 30)
        order = "ORDER-" + uuid4().hex[:10]
        self.apply("ORDER_CREATED", order_id=order, items=[{**base, "quantity": 15}])
        self.stock(self.a, 25, 45)
        self.apply("ORDER_COMPLETED", order_id=order)
        self.stock(self.a, 25, 30)
        status = self.db.session.execute("SELECT status FROM orders WHERE order_id=%s", (order,)).one().status
        self.assertEqual(status, "COMPLETED")
        print(f"{order}: {status}")
        self.apply("PRODUCT_RELEASED", quantity=5, **base)
        self.stock(self.a, 30, 25)
        self.apply("INVENTORY_COUNTED", counted_quantity=8, **base)
        self.stock(self.a, 8, 25)

    def test_multi_sku_order_and_zone_capacity(self):
        zone = "ZONE-" + uuid4().hex[:10]
        other = self.sku + "-B"
        base = {"zone_id": zone}
        self.apply("PRODUCT_RECEIVED", **base, product_id=self.sku, quantity=8)
        self.apply("PRODUCT_RECEIVED", **base, product_id=other, quantity=5)
        query = "SELECT capacity,occupied_quantity FROM zones WHERE zone_id=%s"
        state = self.db.session.execute(query, (zone,)).one()
        self.assertEqual(state.occupied_quantity, 13)
        if state.capacity <= 2**31 - 1:
            large = submit("PRODUCT_RECEIVED", **base, product_id=other, quantity=state.capacity)
            self.committed(large)
            self.assertEqual(self.db.session.execute(query, (zone,)).one().occupied_quantity, 13)
            self.assertEqual(self.db._stock(other, zone)["available_quantity"], 5)

        order = "ORDER-" + uuid4().hex[:10]
        items = [{"zone_id": zone, "product_id": self.sku, "quantity": 3},
                 {"zone_id": zone, "product_id": other, "quantity": 6}]
        rejected = submit("ORDER_CREATED", order_id=order, items=items)
        self.committed(rejected)
        self.assertIsNone(self.db._order(order))
        self.assertEqual(self.db._total(self.sku), (8, 0))
        items[1]["quantity"] = 2
        self.apply("ORDER_CREATED", order_id=order, items=items)
        self.assertEqual(self.db._total(self.sku), (5, 3))
        self.assertEqual(self.db._total(other), (3, 2))
        self.assertEqual(self.db.session.execute(query, (zone,)).one().occupied_quantity, 13)
        self.apply("ORDER_COMPLETED", order_id=order)
        self.assertEqual(self.db.session.execute(query, (zone,)).one().occupied_quantity, 8)

    def test_duplicate(self):
        fields = {"product_id": self.sku, "zone_id": self.a, "quantity": 50, "event_id": str(uuid4()),
                  "timestamp": datetime.now(timezone.utc).isoformat()}
        first = self.apply("PRODUCT_RECEIVED", **fields)
        duplicate = submit("PRODUCT_RECEIVED", **fields)
        self.committed(duplicate)
        self.assertGreater(duplicate["offset"], first.source_offset)
        self.stock(self.a, 50, 0)
        print(f"Один event_id, две позиции Kafka: {first.source_offset} и {duplicate['offset']}")

    def test_projections(self):
        self.apply("PRODUCT_RECEIVED", product_id=self.sku, zone_id=self.a, quantity=100)
        self.stock(self.a, 100, 0)
        total_query = ("SELECT total_available,total_reserved,writetime(total_available) AS written "
                       "FROM inventory_by_product WHERE product_id=%s")
        before = self.db.session.execute(total_query, (self.sku,)).one()
        self.apply("PRODUCT_MOVED", product_id=self.sku, from_zone=self.a, to_zone=self.b, quantity=20)
        product_rows = self.db.session.execute(
            "SELECT zone_id,available_quantity FROM inventory_by_product_zone WHERE product_id=%s", (self.sku,))
        self.assertEqual({r.zone_id: r.available_quantity for r in product_rows}, {self.a: 80, self.b: 20})
        zone_row = self.db.session.execute(
            "SELECT available_quantity,writetime(available_quantity) AS written FROM inventory_by_zone "
            "WHERE zone_id=%s AND product_id=%s",
            (self.b, self.sku)).one()
        total = self.db.session.execute(total_query, (self.sku,)).one()
        self.assertEqual((zone_row.available_quantity, total.total_available, total.total_reserved), (20, 100, 0))
        self.assertGreater(total.written, before.written)
        self.assertEqual(total.written, zone_row.written)
        print(f"{self.sku}: в A 80, в B 20, в таблице зоны B тоже 20, итог 100")

    def test_stale(self):
        base = {"product_id": self.sku, "zone_id": self.a}
        self.apply("PRODUCT_RECEIVED", quantity=100, timestamp="2026-04-01T12:00:00Z", **base)
        self.apply("PRODUCT_SHIPPED", quantity=20, timestamp="2026-04-01T12:05:00Z", **base)
        late = self.apply("PRODUCT_RECEIVED", quantity=50, timestamp="2026-04-01T12:02:00Z",
                          outcome="stale", **base)
        self.stock(self.a, 80, 0)
        print(f"Позднее событие {late.event_id}: {late.outcome}")

    def test_dlq(self):
        reader = Consumer({"bootstrap.servers": BROKERS, "group.id": "demo-" + uuid4().hex,
                           "enable.auto.commit": False})
        try:
            _, start = reader.get_watermark_offsets(TopicPartition(DLQ, 0), timeout=6)
            reader.assign([TopicPartition(DLQ, 0, start)])
            base = {"product_id": self.sku, "zone_id": self.a}
            bad = submit("PRODUCT_SHIPPED", quantity=-5, **base)
            self.committed(bad)
            def receive():
                msg = reader.poll(1)
                if msg is not None and not msg.error():
                    report = json.loads(msg.value())
                    if report["original_event"].get("event_id") == bad["event_id"]:
                        return report
            report = wait(receive, "ошибочное событие в DLQ")
            self.assertEqual(report["original_event"]["quantity"], -5)
            self.assertEqual(report["error_code"], "VALIDATION_ERROR")
            self.assertEqual(report["kafka_metadata"], {"topic": TOPIC, "partition": bad["partition"],
                                                       "offset": bad["offset"]})
            self.assertTrue(report["error_reason"] and report["failed_at"])
            print(f"DLQ: {report['error_reason']}; исходная позиция {bad['partition']}:{bad['offset']}")
            self.apply("PRODUCT_RECEIVED", quantity=7, **base)
            self.stock(self.a, 7, 0)
        finally:
            reader.close()

    def test_schema(self):
        base = {"product_id": self.sku, "zone_id": self.a, "quantity": 5}
        first = self.apply("PRODUCT_RECEIVED", version=1, **base)
        second = self.apply("PRODUCT_RECEIVED", version=2, supplier_id="SUP-001", **base)
        self.assertIsNone(first.supplier_id)
        self.assertEqual(second.supplier_id, "SUP-001")
        self.assertLess(first.source_offset, second.source_offset)
        self.assertEqual(registry("GET", "/subjects/warehouse-events-value/versions"), [1, 2])
        self.assertEqual(registry("GET", "/config/warehouse-events-value")["compatibilityLevel"], "BACKWARD")
        self.stock(self.a, 10, 0)
        print(f"V1 {first.event_id}: NULL; V2 {second.event_id}: {second.supplier_id}")

    def test_monitoring(self):
        self.apply("PRODUCT_RECEIVED", product_id=self.sku, zone_id=self.a, quantity=1)
        metrics = http("http://consumer:8000/metrics").decode()
        for name in ("consumer_lag", "events_processed_total", "event_processing_duration_seconds_bucket",
                     "cassandra_write_errors_total"):
            self.assertIn(name, metrics)
        self.assertIn('consumer_lag{partition="0"}', metrics)
        worker_metrics = http("http://consumer:8000/metrics?include_lag=false").decode()
        self.assertIn("events_processed_total", worker_metrics)
        self.assertNotIn("consumer_lag", worker_metrics)
        self.assertEqual(json.loads(http("http://consumer:8000/health"))["status"], "ok")
        dashboard = json.loads(http("http://grafana:3000/api/dashboards/uid/warehouse"))["dashboard"]
        self.assertGreaterEqual(len(dashboard["panels"]), 3)
        query = urlencode({"query": 'consumer_lag{job="warehouse-lag"}'})
        data = wait(lambda: json.loads(http("http://prometheus:9090/api/v1/query?" + query))["data"]["result"],
                    "метрика lag в Prometheus")
        self.assertEqual(data[0]["metric"]["partition"], "0")
        targets = json.loads(http("http://prometheus:9090/api/v1/targets"))["data"]["activeTargets"]
        worker = next(t for t in targets if t["labels"]["job"] == "warehouse-consumer")
        self.assertIn("include_lag=false", worker["scrapeUrl"])
        print("Grafana:", dashboard["title"], "· панелей:", len(dashboard["panels"]))
