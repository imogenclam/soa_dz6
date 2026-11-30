import json
import unittest
from unittest.mock import Mock, patch

from warehouse.codec import BadRecord, Codec, SCHEMAS
from warehouse.consumer import process_and_commit
from warehouse.domain import InvalidEvent
from warehouse.storage import StorageWriteError


class Delivery(unittest.TestCase):
    def setUp(self):
        self.codec = Codec({v: {"id": 100+v, "schema": (SCHEMAS / f"warehouse-v{v}.avsc").read_text()}
                           for v in (1, 2)})
        self.event = {"event_id": "id", "timestamp": "2026-01-02T00:00:00Z",
                      "event_type": "PRODUCT_RECEIVED", "product_id": "mug", "zone_id": "A", "quantity": 5}
        self.message = Mock()
        self.message.value.return_value = self.codec.encode(self.event, 1)
        self.message.topic.return_value = "warehouse-events"
        self.message.partition.return_value = 0
        self.message.offset.return_value = 23
        self.client = Mock()
        self.client.commit.return_value = []
        self.store = Mock()

    def test_versions_and_invalid_wire(self):
        raw = self.message.value()
        self.assertIsNone(self.codec.decode(raw)["supplier_id"])
        record = dict(self.event, supplier_id="SUP-001")
        with self.assertRaises(BadRecord):
            self.codec.encode(record, 1)
        self.assertEqual(self.codec.decode(self.codec.encode(record, 2))["supplier_id"], "SUP-001")
        for quantity in (2.5, True, "3"):
            with self.subTest(quantity=quantity), self.assertRaises(BadRecord):
                self.codec.encode(dict(self.event, quantity=quantity), 2)
        for invalid in (None, b"", raw + b"!", raw[:-4], bytes([0, 0, 0, 0, 99])):
            with self.subTest(raw=invalid), self.assertRaises(BadRecord):
                self.codec.decode(invalid)

    def test_store_before_offset_commit(self):
        order = []
        self.store.apply.side_effect = lambda *args: order.append("saved") or "applied"
        self.client.commit.side_effect = lambda **kwargs: order.append("committed") or []
        process_and_commit(self.client, self.message, self.codec, self.store, Mock())
        self.assertEqual(order, ["saved", "committed"])
        self.client.commit.assert_called_once_with(message=self.message, asynchronous=False)

    def test_transient_error_keeps_offset(self):
        self.store.apply.side_effect = StorageWriteError("no quorum")
        with patch("warehouse.consumer.publish") as publish, self.assertRaises(StorageWriteError):
            process_and_commit(self.client, self.message, self.codec, self.store, Mock())
        self.client.commit.assert_not_called()
        publish.assert_not_called()

    def test_dlq_needs_broker_confirmation(self):
        self.store.apply.side_effect = InvalidEvent("bad quantity")
        with patch("warehouse.consumer.publish", side_effect=TimeoutError("no ack")), self.assertRaises(TimeoutError):
            process_and_commit(self.client, self.message, self.codec, self.store, Mock())
        self.client.commit.assert_not_called()

    def test_damaged_message_is_preserved_in_dlq(self):
        self.message.value.return_value = b"broken"
        with patch("warehouse.consumer.publish") as publish:
            process_and_commit(self.client, self.message, self.codec, self.store, Mock())
        report = json.loads(publish.call_args.args[-1])
        self.assertEqual(report["original_event"], {"encoding": "base64", "value": "YnJva2Vu"})
        self.assertEqual(report["error_code"], "INVALID_AVRO")
        self.assertEqual(publish.call_args.args[2], b"warehouse-events:0:23")
        self.client.commit.assert_called_once()
        self.store.apply.assert_not_called()
