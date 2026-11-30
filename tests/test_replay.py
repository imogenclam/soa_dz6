import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import call, patch
from uuid import UUID, uuid4

from cassandra.query import BatchStatement
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from warehouse.codec import BROKERS
from warehouse.domain import prepare
from warehouse.storage import Store, StorageWriteError, encode


def allocate_positions(events):
    topic = "warehouse-replay-test"
    config = {"bootstrap.servers": BROKERS}
    partitions = NewTopic(topic, num_partitions=1, replication_factor=1, config={"retention.ms": "3600000"})
    admin = AdminClient(config)
    future = admin.create_topics([partitions], request_timeout=15)[topic]
    try:
        future.result(20)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    producer = Producer({**config, "enable.idempotence": True})
    positions = []
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            positions.append((message.partition(), message.offset()))

    for event in events:
        producer.produce(topic, key="replay", value=event["event_id"], partition=0, on_delivery=delivered)
    remaining = producer.flush(20)
    if remaining or errors or len(positions) != len(events):
        raise RuntimeError(f"failed to allocate test offsets: remaining={remaining}, errors={errors}")
    return positions


class ReplayTest(unittest.TestCase):
    def test_stock_lookup_reads_only_requested_zones_per_product(self):
        store = Store()
        self.addCleanup(store.close)
        first, second = str(uuid4()), str(uuid4())
        inventory = {(first, "A"): 10, (first, "B"): 20, (second, "A"): 30, (second, "B"): 40}
        for (product, zone), quantity in inventory.items():
            store.session.execute(store.stock_writes[0], (product, zone, quantity, 0, 1, None, store.epoch))

        with patch.object(store, "session", wraps=store.session) as session:
            stocks = store._stocks([(first, "A"), (second, "A"), (first, "B"), (first, "missing")])
            session.execute_async.assert_has_calls([
                call(store.stock_query, (first, ["A", "B", "missing"])),
                call(store.stock_query, (second, ["A"])),
            ], any_order=True)
            self.assertEqual(session.execute_async.call_count, 2)

        available = {slot: row["available_quantity"] for slot, row in stocks.items()}
        self.assertEqual(available, {(first, "A"): 10, (first, "B"): 20, (second, "A"): 30})

    def test_existing_zone_and_pre_upgrade_partial_batch(self):
        store = Store()
        self.addCleanup(store.close)
        store.default_capacity = 100
        suffix = uuid4().hex
        zone = f"old-zone-{suffix}"
        seed = {
            "event_id": str(uuid4()), "event_type": "PRODUCT_RECEIVED", "timestamp": "2026-04-01T09:00:00Z",
            "product_id": f"old-a-{suffix}", "zone_id": zone, "quantity": 40,
        }
        pending = {**seed, "event_id": str(uuid4()), "product_id": f"old-b-{suffix}", "quantity": 8}
        following = {**seed, "event_id": str(uuid4()), "quantity": 2}
        p0, p1, p2 = allocate_positions([seed, pending, following])

        # Simulate inventory left by the old schema, before the zones table existed.
        first_plan = prepare(seed, store._stocks, store._total, store._order, store._zone)
        for write in store.stock_writes:
            store.session.execute(write, (seed["product_id"], zone, 40, 0, first_plan["event_us"], None,
                                          store.epoch + p0[1]))
        store.session.execute(store.total_write, (seed["product_id"], 40, 0, store.epoch + p0[1]))
        self.assertIsNone(store.session.execute(store.zone_query, (zone,)).one())
        self.assertEqual(store._zone(zone), (100, 40))

        # An unfinished old plan has no zones field. Only one of its stock views was written.
        plan = prepare(pending, store._stocks, store._total, store._order, lambda _: (100, 40))
        del plan["zones"]
        store.session.execute(store.claim_plan, (UUID(pending["event_id"]), encode(plan), *p1))
        store.session.execute(store.stock_writes[1], (pending["product_id"], zone, 8, 0, plan["event_us"],
                                                     None, store.epoch + p1[1]))
        self.assertEqual(store.apply(pending, *p1), "applied")
        self.assertEqual(store._zone(zone)[1], 48)
        self.assertEqual(store._stock(pending["product_id"], zone)["available_quantity"], 8)

        # An ordinary receipt after migration uses the original zone capacity.
        store.default_capacity = 1
        self.assertEqual(store.apply(following, *p2), "applied")
        self.assertEqual(store._zone(zone), (100, 50))

    def test_timeout_then_old_worker_replays_after_a_newer_event(self):
        suffix = uuid4().hex
        product, zone = f"replay-{suffix}", f"zone-{suffix}"
        receipt = {
            "event_id": str(uuid4()), "event_type": "PRODUCT_RECEIVED", "timestamp": "2026-04-01T12:00:00Z",
            "product_id": product, "zone_id": zone, "quantity": 100,
        }
        shipment = {
            **receipt, "event_id": str(uuid4()), "event_type": "PRODUCT_SHIPPED",
            "timestamp": "2026-04-01T12:05:00Z", "quantity": 40,
        }
        first, second, duplicate = allocate_positions([receipt, shipment, receipt])
        self.assertLess(first[1], second[1])
        self.assertLess(second[1], duplicate[1])

        worker = Store()
        try:
            write = worker._write

            def lose_response(statement, values=None):
                result = write(statement, values)
                if isinstance(statement, BatchStatement):
                    raise StorageWriteError("injected: response lost after Cassandra persisted the batch")
                return result

            with patch.object(worker, "_write", side_effect=lose_response):
                with self.assertRaisesRegex(StorageWriteError, "response lost"):
                    worker.apply(receipt, *first)
            receipt_id = UUID(receipt["event_id"])
            self.assertFalse(worker.session.execute(worker.read_plan, (receipt_id,)).one().done)
            self.assertEqual(worker._total(product), (100, 0))
        finally:
            worker.close()

        delayed = Store()
        self.addCleanup(delayed.close)
        current = Store()
        self.addCleanup(current.close)
        before_batch, resume = Event(), Event()
        real_write = delayed._write

        def pause_batch(statement, values=None):
            if isinstance(statement, BatchStatement):
                before_batch.set()
                if not resume.wait(45):
                    raise TimeoutError("new worker did not finish")
            return real_write(statement, values)

        with patch.object(delayed, "_write", side_effect=pause_batch), ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(delayed.apply, receipt, *first)
            try:
                self.assertTrue(before_batch.wait(20), "the delayed worker did not reach the batch")
                self.assertEqual(current.apply(receipt, *first), "applied")
                self.assertEqual(current._total(product), (100, 0))
                self.assertEqual(current.apply(shipment, *second), "applied")
            finally:
                resume.set()
            self.assertEqual(task.result(20), "duplicate")

        self.assertEqual(current.apply(receipt, *duplicate), "duplicate")
        self.assertEqual(current._total(product), (60, 0))
        self.assertEqual(current._zone(zone)[1], 60)
        self.assertEqual(current._stock(product, zone)["available_quantity"], 60)
        by_zone = current.session.execute(
            "SELECT available_quantity FROM inventory_by_zone WHERE zone_id=%s AND product_id=%s", (zone, product)
        ).one()
        self.assertEqual(by_zone.available_quantity, 60)
        audit = current.session.execute(
            "SELECT source_partition, source_offset FROM processed_events WHERE event_id=%s", (receipt_id,)
        ).one()
        self.assertEqual((audit.source_partition, audit.source_offset), first)


if __name__ == "__main__":
    unittest.main()
