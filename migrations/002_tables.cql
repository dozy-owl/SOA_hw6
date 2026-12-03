CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
  product_id text,
  zone_id text,
  available_quantity int,
  reserved_quantity int,
  PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
  zone_id text,
  product_id text,
  available_quantity int,
  reserved_quantity int,
  PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
  product_id text PRIMARY KEY,
  total_available int,
  total_reserved int,
  last_event_ts bigint
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_events_by_product (
  product_id text,
  event_ts timestamp,
  event_id text,
  zone_id text,
  event_type text,
  delta_available int,
  delta_reserved int,
  PRIMARY KEY ((product_id), event_ts, event_id, zone_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC, zone_id ASC);

CREATE TABLE IF NOT EXISTS warehouse.orders (
  order_id text PRIMARY KEY,
  status text,
  items text
);

CREATE TABLE IF NOT EXISTS warehouse.processed_events (
  event_id text PRIMARY KEY,
  event_type text,
  status text,
  processed_at timestamp
);
