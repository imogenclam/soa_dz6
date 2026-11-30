import unittest
from copy import deepcopy
from uuid import uuid4

from warehouse.domain import (
    COMPLETED, COUNTED, CREATED, MAX_ORDER_LINES, MOVED, RECEIVED, RELEASED, RESERVED, SHIPPED,
    InvalidEvent, event_time, event_uuid, prepare,
)


class WarehouseRulesTest(unittest.TestCase):
    def setUp(self):
        self.stocks = {}
        self.totals = {}
        self.orders = {}
        self.zones = {}
        self.default_capacity = 1_000_000
        self.minute = 0

    def send(self, kind, *, at=None, **fields):
        self.minute += 1
        at = at or f"2026-04-01T12:{self.minute:02}:00Z"
        event = {"event_id": str(uuid4()), "event_type": kind, "timestamp": at, **fields}
        plan = prepare(
            event, lambda slots: {slot: self.stocks[slot] for slot in slots if slot in self.stocks},
            lambda product: self.totals.get(product, (0, 0)), self.orders.get,
            lambda zone: self.zones.get(zone, (self.default_capacity, 0)),
        )
        for row in plan["stocks"]:
            self.stocks[row["product_id"], row["zone_id"]] = {**row, "last_event_us": plan["event_us"]}
        for row in plan["totals"]:
            self.totals[row["product_id"]] = row["total_available"], row["total_reserved"]
        for row in plan["zones"]:
            self.zones[row["zone_id"]] = row["capacity"], row["occupied_quantity"]
        if order := plan["order"]:
            self.orders[order["order_id"]] = {**order, "last_event_us": plan["event_us"]}
        return plan

    def slot(self, product, zone):
        row = self.stocks[product, zone]
        return row["available_quantity"], row["reserved_quantity"]

    def test_full_cycle(self):
        sku = {"product_id": "SKU-001", "zone_id": "A"}
        self.send(RECEIVED, **sku, quantity=100)
        self.send(RESERVED, **sku, quantity=30)
        self.assertEqual(self.slot("SKU-001", "A"), (70, 30))
        self.assertEqual(self.zones["A"][1], 100)
        self.send(MOVED, product_id="SKU-001", from_zone="A", to_zone="B", quantity=20)
        self.send(SHIPPED, **sku, quantity=10)
        self.assertEqual(self.slot("SKU-001", "A"), (40, 30))
        self.assertEqual(self.slot("SKU-001", "B"), (20, 0))
        self.assertEqual(self.totals["SKU-001"], (60, 30))
        self.assertEqual((self.zones["A"][1], self.zones["B"][1]), (70, 20))

        self.send(CREATED, order_id="O-1", items=[{**sku, "quantity": 15}])
        self.assertEqual(self.orders["O-1"]["status"], "CREATED")
        self.assertEqual(self.slot("SKU-001", "A"), (25, 45))
        self.assertEqual(self.zones["A"][1], 70)
        self.send(COMPLETED, order_id="O-1")
        self.assertEqual(self.orders["O-1"]["status"], "COMPLETED")
        self.assertEqual(self.slot("SKU-001", "A"), (25, 30))
        self.assertEqual(self.zones["A"][1], 55)
        self.send(RELEASED, **sku, quantity=10)
        self.assertEqual(self.totals["SKU-001"], (55, 20))
        self.send(COUNTED, **sku, counted_quantity=0)
        self.assertEqual(self.slot("SKU-001", "A"), (0, 20))
        self.assertEqual(self.totals["SKU-001"], (20, 20))
        self.assertEqual(self.zones["A"][1], 20)

    def test_capacity_counts_all_skus_and_rejects_the_whole_move(self):
        self.default_capacity = 10
        self.send(RECEIVED, product_id="cup", zone_id="A", quantity=6)
        self.send(RECEIVED, product_id="jar", zone_id="A", quantity=4)
        self.send(RESERVED, product_id="cup", zone_id="A", quantity=2)
        self.send(RELEASED, product_id="cup", zone_id="A", quantity=1)
        self.assertEqual(self.zones["A"], (10, 10))
        self.default_capacity = 100
        self.send(RECEIVED, product_id="cup", zone_id="B", quantity=10)
        snapshot = deepcopy((self.stocks, self.totals, self.zones))
        with self.assertRaisesRegex(InvalidEvent, "capacity"):
            self.send(MOVED, product_id="cup", from_zone="B", to_zone="A", quantity=1)
        self.assertEqual((self.stocks, self.totals, self.zones), snapshot)
        with self.assertRaisesRegex(InvalidEvent, "capacity"):
            self.send(COUNTED, product_id="jar", zone_id="A", counted_quantity=5)
        self.send(MOVED, product_id="cup", from_zone="A", to_zone="B", quantity=2)
        self.assertEqual((self.zones["A"], self.zones["B"]), ((10, 8), (100, 12)))

    def test_timestamps_across_both_move_zones(self):
        self.send(RECEIVED, product_id="cup", zone_id="A", quantity=100, at="2026-04-01T12:00:00Z")
        self.send(SHIPPED, product_id="cup", zone_id="A", quantity=20, at="2026-04-01T12:05:00Z")
        stale = self.send(RECEIVED, product_id="cup", zone_id="A", quantity=50, at="2026-04-01T12:02:00Z")
        self.assertEqual((stale["outcome"], self.totals["cup"]), ("stale", (80, 0)))
        self.send(RECEIVED, product_id="cup", zone_id="B", quantity=12, at="2026-04-01T12:10:00Z")
        stale = self.send(MOVED, product_id="cup", from_zone="A", to_zone="B", quantity=10,
                          at="2026-04-01T12:09:00Z")
        self.assertEqual((stale["outcome"], self.slot("cup", "A"), self.slot("cup", "B")),
                         ("stale", (80, 0), (12, 0)))
        self.send(RECEIVED, product_id="cup", zone_id="C", quantity=1, at="2026-04-01T12:03:00Z")
        self.assertEqual(self.totals["cup"], (93, 0))

    def test_equal_timestamp_and_submillisecond_precision(self):
        sku = {"product_id": "cup", "zone_id": "A", "quantity": 1}
        first = self.send(RECEIVED, **sku, at="2026-04-01T12:00:00.000002Z")
        equal = self.send(RECEIVED, **sku, at="2026-04-01T15:00:00.000002+03:00")
        self.assertEqual(first["event_us"], equal["event_us"])
        old = self.send(RECEIVED, **sku, at="2026-04-01T12:00:00.000001Z")
        self.assertEqual(old["outcome"], "stale")
        self.assertEqual(self.totals["cup"], (2, 0))

    def test_order_is_all_or_nothing_and_uses_stored_lines(self):
        cup = {"product_id": "cup", "zone_id": "A"}
        jar = {"product_id": "jar", "zone_id": "B"}
        self.send(RECEIVED, **cup, quantity=10)
        self.send(RECEIVED, **jar, quantity=10)
        snapshot = deepcopy(self.stocks)
        with self.assertRaises(InvalidEvent):
            self.send(CREATED, order_id="bad", items=[{**cup, "quantity": 1}, {**jar, "quantity": 11}])
        self.assertEqual(self.stocks, snapshot)
        lines = [{**cup, "quantity": 3}, {**jar, "quantity": 2}, {**cup, "quantity": 2}]
        self.send(CREATED, order_id="O", items=lines)
        self.assertEqual((self.slot("cup", "A"), self.slot("jar", "B")), ((5, 5), (8, 2)))
        self.assertEqual(len(self.orders["O"]["items"]), 2)
        self.send(COMPLETED, order_id="O")
        self.assertEqual((self.slot("cup", "A"), self.slot("jar", "B")), ((5, 0), (8, 0)))
        with self.assertRaises(InvalidEvent):
            self.send(COMPLETED, order_id="O")

    def test_order_waits_for_valid_timestamp_on_every_line(self):
        cup = {"product_id": "cup", "zone_id": "A"}
        self.send(RECEIVED, **cup, quantity=20)
        self.send(CREATED, order_id="O", items=[{**cup, "quantity": 5}])
        self.send(RECEIVED, **cup, quantity=3, at="2026-04-01T12:05:00Z")
        stale = self.send(COMPLETED, order_id="O", at="2026-04-01T12:04:00Z")
        self.assertEqual(stale["outcome"], "stale")
        self.assertEqual(self.orders["O"]["status"], "CREATED")
        self.assertEqual(self.slot("cup", "A"), (18, 5))

    def test_supplier_on_receipt_and_audit(self):
        sku = {"product_id": "cup", "zone_id": "A", "quantity": 1}
        v1 = self.send(RECEIVED, **sku)
        v2 = self.send(RECEIVED, **sku, supplier_id="SUP-1")
        self.assertEqual((v1["supplier_id"], v2["supplier_id"]), (None, "SUP-1"))
        self.send(SHIPPED, **sku)
        self.assertEqual(self.stocks["cup", "A"]["supplier_id"], "SUP-1")
        self.send(RECEIVED, **sku)
        self.assertIsNone(self.stocks["cup", "A"]["supplier_id"])

    def test_bad_input_is_permanent(self):
        sku = {"product_id": "cup", "zone_id": "A"}
        invalid = [
            (RECEIVED, {**sku, "quantity": -5}), (RECEIVED, {**sku, "quantity": True}),
            (SHIPPED, {**sku, "quantity": 1}), (RELEASED, {**sku, "quantity": 1}),
            (MOVED, {"product_id": "cup", "from_zone": "A", "to_zone": "A", "quantity": 1}),
            (COUNTED, {**sku, "counted_quantity": -1}),
            (CREATED, {"order_id": "O", "items": [{**sku, "quantity": 1}] * (MAX_ORDER_LINES + 1)}),
            (COMPLETED, {"order_id": "missing"}),
        ]
        for kind, fields in invalid:
            with self.subTest(kind=kind, fields=fields), self.assertRaises(InvalidEvent):
                self.send(kind, **fields)
        self.assertEqual((self.stocks, self.orders, self.totals), ({}, {}, {}))
        with self.assertRaises(InvalidEvent):
            event_time("2026-05-12T10:00:00")
        with self.assertRaises(InvalidEvent):
            event_uuid({"event_id": "123"})


if __name__ == "__main__":
    unittest.main()
