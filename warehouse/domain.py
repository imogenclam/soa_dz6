from collections import defaultdict
from datetime import datetime, timezone
from uuid import UUID


RECEIVED = "PRODUCT_RECEIVED"
SHIPPED = "PRODUCT_SHIPPED"
MOVED = "PRODUCT_MOVED"
RESERVED = "PRODUCT_RESERVED"
RELEASED = "PRODUCT_RELEASED"
COUNTED = "INVENTORY_COUNTED"
CREATED = "ORDER_CREATED"
COMPLETED = "ORDER_COMPLETED"
EVENT_TYPES = {RECEIVED, SHIPPED, MOVED, RESERVED, RELEASED, COUNTED, CREATED, COMPLETED}
MAX_ORDER_LINES = 16
MAX_QUANTITY = 2**63 - 1
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class InvalidEvent(ValueError):
    """The event cannot be applied even when all dependencies are healthy."""


def event_uuid(event):
    try:
        return UUID(str(event.get("event_id")))
    except (ValueError, AttributeError) as exc:
        raise InvalidEvent("event_id must be a UUID") from exc


def event_time(raw):
    if not isinstance(raw, str):
        raise InvalidEvent("timestamp must be an ISO 8601 date with a UTC offset")
    try:
        stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError("timezone is missing")
        stamp = stamp.astimezone(timezone.utc)
    except (ValueError, OverflowError) as exc:
        raise InvalidEvent("timestamp must be an ISO 8601 date with a UTC offset") from exc
    elapsed = stamp - EPOCH
    micros = (elapsed.days * 86400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds
    return stamp.isoformat(), micros


def identifier(data, field):
    value = data.get(field)
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > 128:
        raise InvalidEvent(f"{field} must be a nonempty identifier of at most 128 bytes")
    return value


def amount(data, field="quantity", minimum=1):
    value = data.get(field)
    if type(value) is not int or not minimum <= value <= MAX_QUANTITY:
        raise InvalidEvent(f"{field} must be an integer between {minimum} and {MAX_QUANTITY}")
    return value


def order_items(raw):
    if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_ORDER_LINES:
        raise InvalidEvent(f"an order must contain 1 to {MAX_ORDER_LINES} lines")
    quantities = defaultdict(int)
    for item in raw:
        if not isinstance(item, dict):
            raise InvalidEvent("each order line must be an object")
        slot = identifier(item, "product_id"), identifier(item, "zone_id")
        quantities[slot] += amount(item)
        if quantities[slot] > MAX_QUANTITY:
            raise InvalidEvent("the combined order quantity is too large")
    return [
        {"product_id": product, "zone_id": zone, "quantity": quantity}
        for (product, zone), quantity in sorted(quantities.items())
    ]


def prepare(event, read_stocks, read_total, read_order, read_zone):
    """Calculate absolute values without writing any row."""
    kind = event.get("event_type")
    if not isinstance(kind, str) or kind not in EVENT_TYPES:
        raise InvalidEvent(f"unsupported event_type: {kind}")
    stamp, micros = event_time(event.get("timestamp"))
    supplier = identifier(event, "supplier_id") if event.get("supplier_id") is not None else None
    plan = {
        "event_type": kind, "event_time": stamp, "event_us": micros, "supplier_id": supplier,
        "outcome": "applied", "stocks": [], "totals": [], "zones": [], "order": None,
    }
    changes = {}
    order = None
    if kind in (CREATED, COMPLETED):
        order_id = identifier(event, "order_id")
        previous = read_order(order_id)
        if previous and micros < previous["last_event_us"]:
            return {**plan, "outcome": "stale"}
        if kind == CREATED:
            if previous:
                raise InvalidEvent(f"order {order_id} already exists")
            items = order_items(event.get("items"))
            status = "CREATED"
        else:
            if not previous or previous["status"] != "CREATED":
                raise InvalidEvent(f"order {order_id} must be CREATED before completion")
            items = previous["items"]
            status = "COMPLETED"
        order = {"order_id": order_id, "status": status, "items": items}
        for item in items:
            q = item["quantity"]
            slot = item["product_id"], item["zone_id"]
            changes[slot] = (-q, q) if kind == CREATED else (0, -q)
    else:
        product = identifier(event, "product_id")
        if kind == MOVED:
            source, destination = identifier(event, "from_zone"), identifier(event, "to_zone")
            if source == destination:
                raise InvalidEvent("a move requires two different zones")
            q = amount(event)
            changes[product, source] = -q, 0
            changes[product, destination] = q, 0
        else:
            zone = identifier(event, "zone_id")
            if kind == COUNTED:
                changes[product, zone] = amount(event, "counted_quantity", 0), 0
            else:
                q = amount(event)
                changes[product, zone] = {
                    RECEIVED: (q, 0), SHIPPED: (-q, 0),
                    RESERVED: (-q, q), RELEASED: (q, -q),
                }[kind]

    current = read_stocks(changes)
    if any(micros < row["last_event_us"] for row in current.values()):
        return {**plan, "outcome": "stale"}

    deltas = defaultdict(lambda: [0, 0])
    occupancy_changes = defaultdict(int)
    for (product, zone), (available_delta, reserved_delta) in changes.items():
        old = current.get((product, zone), {})
        available = old.get("available_quantity", 0)
        reserved = old.get("reserved_quantity", 0)
        next_available = available_delta if kind == COUNTED else available + available_delta
        next_reserved = reserved + reserved_delta
        if min(next_available, next_reserved) < 0:
            raise InvalidEvent(f"insufficient stock or reservation for {product} in {zone}")
        if max(next_available, next_reserved) > MAX_QUANTITY:
            raise InvalidEvent(f"quantity overflow for {product} in {zone}")
        plan["stocks"].append({
            "product_id": product, "zone_id": zone, "available_quantity": next_available,
            "reserved_quantity": next_reserved,
            "supplier_id": supplier if kind == RECEIVED else old.get("supplier_id"),
        })
        deltas[product][0] += next_available - available
        deltas[product][1] += next_reserved - reserved
        occupancy_changes[zone] += next_available + next_reserved - available - reserved

    for zone, change in occupancy_changes.items():
        capacity, occupied = read_zone(zone)
        after = occupied + change
        if after > capacity:
            raise InvalidEvent(f"zone {zone} capacity {capacity} would be exceeded by {after - capacity}")
        if after < 0:
            raise RuntimeError(f"zone {zone} occupancy disagrees with stock balances")
        plan["zones"].append({"zone_id": zone, "capacity": capacity, "occupied_quantity": after})

    for product, (available_delta, reserved_delta) in deltas.items():
        old_available, old_reserved = read_total(product)
        totals = old_available + available_delta, old_reserved + reserved_delta
        if max(totals) > MAX_QUANTITY:
            raise InvalidEvent(f"quantity overflow for {product}")
        plan["totals"].append({
            "product_id": product, "total_available": totals[0], "total_reserved": totals[1],
        })
    plan["order"] = order
    return plan
