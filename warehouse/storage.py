import argparse
import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import Cluster, EXEC_PROFILE_DEFAULT, ExecutionProfile, NoHostAvailable
from cassandra.connection import ConnectionException
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from .domain import MAX_QUANTITY, InvalidEvent, event_uuid, prepare


LOG = logging.getLogger(__name__)
KEYSPACE = "warehouse"
TOPIC = "warehouse-events"
QUORUM = ConsistencyLevel.QUORUM
DATABASE_ERRORS = (DriverException, NoHostAvailable, ConnectionException, OSError)
STOCK_COLUMNS = "product_id, zone_id, available_quantity, reserved_quantity, last_event_us, supplier_id"


def cluster_client():
    hosts = os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
    dc = os.getenv("CASSANDRA_DC", "dc1")
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=dc)),
        consistency_level=QUORUM,
        serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL,
        request_timeout=10,
    )
    return Cluster(
        contact_points=[host.strip() for host in hosts if host.strip()],
        protocol_version=4, execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )


def migrate():
    schema = Path(__file__).resolve().parents[1] / "infra" / "schema.cql"
    dc = os.getenv("CASSANDRA_DC", "dc1").replace("'", "''")
    with cluster_client() as cluster:
        session = cluster.connect()
        for statement in schema.read_text(encoding="utf-8").replace("'dc1'", f"'{dc}'").split(";"):
            if statement.strip():
                session.execute(statement)
        session.set_keyspace(KEYSPACE)
        session.execute(
            "INSERT INTO stream_clock (topic, epoch_us) VALUES (%s, %s) IF NOT EXISTS",
            (TOPIC, time.time_ns() // 1000),
        )


def encode(data):
    return json.dumps(data, separators=(",", ":"), ensure_ascii=False)


class StorageWriteError(RuntimeError):
    pass


class Store:
    def __init__(self):
        self.default_capacity = int(os.getenv("ZONE_CAPACITY", "1000000"))
        if not 1 <= self.default_capacity <= MAX_QUANTITY:
            raise ValueError("ZONE_CAPACITY must be a positive bigint")
        self.cluster = cluster_client()
        try:
            self.session = self.cluster.connect(KEYSPACE)
            self.read_clock = self.session.prepare("SELECT epoch_us FROM stream_clock WHERE topic = ?")
            clock = self.session.execute(self.read_clock, (TOPIC,)).one()
            if clock is None:
                raise RuntimeError("warehouse migrations have not finished")
            self.epoch = clock.epoch_us
            self.read_plan = self.session.prepare(
                "SELECT plan_json, source_partition, source_offset, done FROM event_plans WHERE event_id = ?"
            )
            self.claim_plan = self.session.prepare(
                "INSERT INTO event_plans (event_id, plan_json, source_partition, source_offset, done) "
                "VALUES (?, ?, ?, ?, false) IF NOT EXISTS"
            )
            self.finish_plan = self.session.prepare("UPDATE event_plans SET done = true WHERE event_id = ? IF done = false")
            self.stock_query = self.session.prepare(
                "SELECT zone_id, available_quantity, reserved_quantity, last_event_us, supplier_id "
                "FROM inventory_by_product_zone WHERE product_id = ? AND zone_id IN ?"
            )
            self.total_query = self.session.prepare(
                "SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = ?"
            )
            self.zone_query = self.session.prepare(
                "SELECT capacity, occupied_quantity FROM zones WHERE zone_id = ?"
            )
            self.legacy_stock = self.session.prepare(
                "SELECT product_id, available_quantity, reserved_quantity, "
                "writetime(available_quantity) AS written FROM inventory_by_zone WHERE zone_id = ?"
            )
            self.order_query = self.session.prepare(
                "SELECT status, items_json, last_event_us FROM orders WHERE order_id = ?"
            )
            self.stock_writes = [
                self.session.prepare(
                    f"INSERT INTO {table} ({STOCK_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?"
                )
                for table in ("inventory_by_product_zone", "inventory_by_zone")
            ]
            self.total_write = self.session.prepare(
                "INSERT INTO inventory_by_product (product_id, total_available, total_reserved) "
                "VALUES (?, ?, ?) USING TIMESTAMP ?"
            )
            self.zone_write = self.session.prepare(
                "INSERT INTO zones (zone_id, capacity, occupied_quantity) VALUES (?, ?, ?) USING TIMESTAMP ?"
            )
            self.order_write = self.session.prepare(
                "INSERT INTO orders (order_id, status, items_json, last_event_us) "
                "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
            )
            self.audit_write = self.session.prepare(
                "INSERT INTO processed_events (event_id, event_type, event_time, supplier_id, outcome, "
                "source_partition, source_offset) VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?"
            )
        except Exception:
            self.close()
            raise

    def close(self):
        self.cluster.shutdown()

    def healthy(self):
        try:
            return self.session.execute(self.read_clock, (TOPIC,), timeout=2).one() is not None
        except DATABASE_ERRORS:
            return False

    def _stocks(self, slots):
        zones_by_product = defaultdict(list)
        for product, zone in slots:
            zones_by_product[product].append(zone)

        reads = {
            product: self.session.execute_async(self.stock_query, (product, zones))
            for product, zones in zones_by_product.items()
        }
        stocks = {}
        for product, future in reads.items():
            for row in future.result():
                stock = row._asdict()
                zone = stock.pop("zone_id")
                stocks[product, zone] = stock
        return stocks

    def _stock(self, product, zone):
        slot = (product, zone)
        return self._stocks([slot]).get(slot)

    def _total(self, product):
        row = self.session.execute(self.total_query, (product,)).one()
        return (row.total_available, row.total_reserved) if row else (0, 0)

    def _zone(self, zone):
        row = self.session.execute(self.zone_query, (zone,)).one()
        if row:
            return row.capacity, row.occupied_quantity
        # Older installations may already have goods in this zone.
        rows = self.session.execute(self.legacy_stock, (zone,))
        occupied = sum(item.available_quantity + item.reserved_quantity for item in rows)
        return max(self.default_capacity, occupied), occupied

    def _order(self, order_id):
        row = self.session.execute(self.order_query, (order_id,)).one()
        if row:
            return {"status": row.status, "items": json.loads(row.items_json), "last_event_us": row.last_event_us}
        return None

    def _write(self, statement, values=None):
        try:
            return self.session.execute(statement, values)
        except DATABASE_ERRORS as exc:
            raise StorageWriteError(str(exc)) from exc

    def apply(self, event, partition, offset):
        event_id = event_uuid(event)
        row = self.session.execute(self.read_plan, (event_id,)).one()
        if row is None:
            try:
                plan = prepare(event, self._stocks, self._total, self._order, self._zone)
            except InvalidEvent:
                # Another consumer may already have started this event during a rebalance.
                row = self.session.execute(self.read_plan, (event_id,)).one()
                if row is None:
                    raise
            else:
                claim = self._write(self.claim_plan, (event_id, encode(plan), partition, offset))
                if claim.was_applied:
                    finished = self._finish(event_id, plan, partition, offset)
                    return plan["outcome"] if finished else "duplicate"
                row = self.session.execute(self.read_plan, (event_id,)).one()

        if row is None:
            raise RuntimeError("the claimed event plan is not readable yet")
        if row.done:
            return "duplicate"
        plan = json.loads(row.plan_json)
        finished = self._finish(event_id, plan, row.source_partition, row.source_offset)
        original = (partition, offset) == (row.source_partition, row.source_offset)
        return plan["outcome"] if finished and original else "duplicate"

    def _finish(self, event_id, plan, partition, offset):
        # All records for this warehouse share a single Kafka partition.
        # Replaying a saved plan therefore cannot overwrite a newer offset.
        write_time = self.epoch + offset
        zones = plan["zones"] if "zones" in plan else self._legacy_zones(plan["stocks"], write_time)
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=QUORUM)
        for stock in plan["stocks"]:
            values = (
                stock["product_id"], stock["zone_id"], stock["available_quantity"],
                stock["reserved_quantity"], plan["event_us"], stock["supplier_id"], write_time,
            )
            for statement in self.stock_writes:
                batch.add(statement, values)
        for total in plan["totals"]:
            batch.add(self.total_write, (
                total["product_id"], total["total_available"], total["total_reserved"], write_time,
            ))
        for zone in zones:
            batch.add(self.zone_write, (zone["zone_id"], zone["capacity"], zone["occupied_quantity"], write_time))
        order = plan["order"]
        if order:
            batch.add(self.order_write, (
                order["order_id"], order["status"], encode(order["items"]), plan["event_us"], write_time,
            ))
        batch.add(self.audit_write, (
            event_id, plan["event_type"], datetime.fromisoformat(plan["event_time"]), plan["supplier_id"],
            plan["outcome"], partition, offset, write_time,
        ))
        self._write(batch)
        return self._write(self.finish_plan, (event_id,)).was_applied

    def _legacy_zones(self, stocks, write_time):
        # A pre-upgrade batch may already have applied some of these absolute quantities.
        replacements = {}
        for stock in stocks:
            positions = replacements.setdefault(stock["zone_id"], {})
            positions[stock["product_id"]] = stock["available_quantity"] + stock["reserved_quantity"]
        result = []
        for zone, positions in replacements.items():
            rows = self.session.execute(self.legacy_stock, (zone,))
            current = {r.product_id: (r.available_quantity + r.reserved_quantity, r.written) for r in rows}
            occupied = sum(quantity for quantity, _ in current.values())
            after = occupied
            for product, quantity in positions.items():
                previous, written = current.get(product, (0, None))
                if written is None or written <= write_time:
                    after += quantity - previous
            existing = self.session.execute(self.zone_query, (zone,)).one()
            capacity = existing.capacity if existing else max(self.default_capacity, occupied, after)
            result.append({"zone_id": zone, "capacity": capacity, "occupied_quantity": after})
        return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("command", choices=["migrate"])
    cli.parse_args()
    logging.basicConfig(level=logging.INFO)
    migrate()
    LOG.info("warehouse schema is ready")
