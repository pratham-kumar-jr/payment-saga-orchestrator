-- Order Service schema. Owns the orders aggregate and nothing else.
-- No other service can reach these tables (ADR-0003).

CREATE TABLE orders (
  order_id         uuid        PRIMARY KEY,
  customer_id      uuid        NOT NULL,
  status           text        NOT NULL
                               CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED')),
  total_amount     bigint      NOT NULL CHECK (total_amount >= 0),
  currency         char(3)     NOT NULL,
  -- Opaque gateway reference. The browser authorised before POST /orders,
  -- so no card data reaches this database (ADR-0012).
  authorization_id text        NOT NULL,
  cancel_reason    text,
  -- Soft delete. The saga and its events keep referencing the order, so the row
  -- is never removed; reads filter it out.
  deleted_at       timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);

-- Keyed by sku, matching reservation_items, so an item list means the same
-- thing on both sides of ReserveInventory. One line per sku, quantities merged.
CREATE TABLE order_items (
  order_id   uuid   NOT NULL REFERENCES orders(order_id),
  sku        text   NOT NULL,
  quantity   int    NOT NULL CHECK (quantity > 0),
  unit_price bigint NOT NULL CHECK (unit_price >= 0),
  PRIMARY KEY (order_id, sku)
);

-- ------------------------------------------------------------- outbox ------
-- Solves the dual-write problem: the handler only ever writes to this
-- database, and a relay publishes from here (ADR-0006). Commit the business
-- rows and the outbox row in one transaction, or neither lands.
CREATE TABLE outbox (
  id            bigserial   PRIMARY KEY,
  topic         text        NOT NULL,
  partition_key text        NOT NULL,
  headers       jsonb       NOT NULL,
  payload       jsonb       NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);

-- Partial index, so the relay's poll stays cheap no matter how large the
-- table grows. Without it the poll degrades as published rows accumulate.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- -------------------------------------------------------------- inbox ------
-- Consumer idempotency. The dedupe insert shares a transaction with the
-- business writes, so there is no window where "handled" is recorded without
-- the work being done (ADR-0007).
--
-- consumer_group is part of the key because two services legitimately process
-- the same message.
CREATE TABLE processed_messages (
  consumer_group text        NOT NULL,
  message_id     text        NOT NULL,
  processed_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, message_id)
);

-- Pruned nightly; the window only has to outlive the longest retry tier.
CREATE INDEX processed_messages_processed_at ON processed_messages (processed_at);
