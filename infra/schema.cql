CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    last_event_us bigint,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    last_event_us bigint,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY,
    total_available bigint,
    total_reserved bigint
);

CREATE TABLE IF NOT EXISTS warehouse.zones (
    zone_id text PRIMARY KEY,
    capacity bigint,
    occupied_quantity bigint
);

CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text PRIMARY KEY,
    status text,
    items_json text,
    last_event_us bigint
);

CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id uuid PRIMARY KEY,
    event_type text,
    event_time timestamp,
    source_partition int,
    source_offset bigint,
    outcome text
);

CREATE TABLE IF NOT EXISTS warehouse.event_plans (
    event_id uuid PRIMARY KEY,
    plan_json text,
    source_partition int,
    source_offset bigint,
    done boolean
);

CREATE TABLE IF NOT EXISTS warehouse.stream_clock (
    topic text PRIMARY KEY,
    epoch_us bigint
);

ALTER TABLE warehouse.inventory_by_product_zone ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.inventory_by_zone ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.processed_events ADD IF NOT EXISTS supplier_id text;
