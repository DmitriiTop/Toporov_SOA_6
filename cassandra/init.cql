CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 3
};

ALTER KEYSPACE warehouse
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 3
};

USE warehouse;

CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text PRIMARY KEY,
    total_available int,
    total_reserved int
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id text PRIMARY KEY,
    status text,
    items text
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS last_product_events (
    product_id text PRIMARY KEY,
    last_timestamp bigint
);