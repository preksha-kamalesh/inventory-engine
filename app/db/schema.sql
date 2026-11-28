-- Aptos P1: Omnichannel Inventory Reservation and Allocation Schema

CREATE TABLE sku_prices (
    sku_id      TEXT NOT NULL PRIMARY KEY,
    price_cents INT  NOT NULL CHECK (price_cents > 0)
);

CREATE TABLE fulfillment_nodes (
    node_id   TEXT NOT NULL PRIMARY KEY,
    latitude  DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180)
);

CREATE TABLE inventory_balances (
    sku_id            TEXT NOT NULL,
    node_id           TEXT NOT NULL,
    physical_initial  INT  NOT NULL,
    safety_stock      INT  NOT NULL DEFAULT 0,
    initial_sellable  INT  NOT NULL
        GENERATED ALWAYS AS (GREATEST(0, physical_initial - safety_stock)) STORED,
    available         INT  NOT NULL,
    reserved          INT  NOT NULL DEFAULT 0,
    sold              INT  NOT NULL DEFAULT 0,

    PRIMARY KEY (sku_id, node_id),

    CONSTRAINT chk_physical_gte_0   CHECK (physical_initial >= 0),
    CONSTRAINT chk_safety_gte_0     CHECK (safety_stock     >= 0),
    CONSTRAINT chk_available_gte_0  CHECK (available        >= 0),
    CONSTRAINT chk_reserved_gte_0   CHECK (reserved         >= 0),
    CONSTRAINT chk_sold_gte_0       CHECK (sold             >= 0),
    CONSTRAINT chk_conservation     CHECK (
        sold + reserved + available = GREATEST(0, physical_initial - safety_stock)
    ),
    CONSTRAINT chk_safety_floor     CHECK (
        physical_initial - sold >= LEAST(physical_initial, safety_stock)
    )
);

CREATE TABLE reservations (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id       TEXT        NOT NULL,
    customer_location JSONB,
    status            TEXT        NOT NULL DEFAULT 'ACTIVE',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at        TIMESTAMPTZ NOT NULL,

    CONSTRAINT chk_reservation_status CHECK (
        status IN ('ACTIVE', 'CHECKOUT_LOCKED', 'CONFIRMED', 'RELEASED', 'EXPIRED')
    )
);

CREATE TABLE reservation_holds (
    reservation_id UUID NOT NULL REFERENCES reservations(id),
    sku_id         TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    quantity       INT  NOT NULL,

    PRIMARY KEY (reservation_id, sku_id, node_id),

    CONSTRAINT chk_hold_qty_positive CHECK (quantity > 0),
    CONSTRAINT fk_hold_inventory
        FOREIGN KEY (sku_id, node_id) REFERENCES inventory_balances(sku_id, node_id)
);

CREATE TABLE orders (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    reservation_id    UUID        NOT NULL REFERENCES reservations(id),
    customer_id       TEXT        NOT NULL,
    customer_location JSONB,
    status            TEXT        NOT NULL DEFAULT 'PENDING',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    CONSTRAINT uq_order_reservation UNIQUE (reservation_id),
    CONSTRAINT chk_order_status CHECK (
        status IN ('PENDING', 'PAYMENT_UNKNOWN', 'CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED')
    )
);

CREATE TABLE order_lines (
    order_id UUID NOT NULL REFERENCES orders(id),
    sku_id   TEXT NOT NULL,
    quantity INT  NOT NULL,

    PRIMARY KEY (order_id, sku_id),

    CONSTRAINT chk_line_qty_positive CHECK (quantity > 0)
);

CREATE TABLE sagas (
    order_id      UUID        PRIMARY KEY REFERENCES orders(id),
    state         TEXT        NOT NULL DEFAULT 'CHARGING',
    lease_owner   TEXT,
    lease_until   TIMESTAMPTZ,
    lease_version INT         NOT NULL DEFAULT 1,
    next_retry_at TIMESTAMPTZ,
    attempts      INT         NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    CONSTRAINT chk_saga_state CHECK (
        state IN ('CHARGING', 'PAYMENT_SUCCEEDED', 'PAYMENT_UNKNOWN', 'COMPLETED', 'FAILED')
    ),
    CONSTRAINT chk_lease_version_positive CHECK (lease_version > 0),
    CONSTRAINT chk_attempts_non_negative  CHECK (attempts >= 0)
);

CREATE TABLE payments (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id     UUID        NOT NULL REFERENCES orders(id),
    provider_key TEXT        NOT NULL,
    amount_cents INT         NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'PENDING',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    CONSTRAINT chk_payment_status CHECK (
        status IN ('PENDING', 'CHARGED', 'DECLINED', 'TIMEOUT', 'VOID')
    ),
    CONSTRAINT chk_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT uq_payment_order    UNIQUE (order_id),
    CONSTRAINT uq_payment_provider UNIQUE (provider_key)
);

CREATE TABLE allocations (
    order_id UUID NOT NULL REFERENCES orders(id),
    sku_id   TEXT NOT NULL,
    node_id  TEXT NOT NULL,
    quantity INT  NOT NULL,

    PRIMARY KEY (order_id, sku_id, node_id),

    CONSTRAINT chk_alloc_qty_positive CHECK (quantity > 0),
    CONSTRAINT fk_alloc_inventory
        FOREIGN KEY (sku_id, node_id) REFERENCES inventory_balances(sku_id, node_id)
);

CREATE TABLE allocation_explanations (
    order_id   UUID        PRIMARY KEY REFERENCES orders(id),
    trace      TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE idempotency_keys (
    scope         TEXT        NOT NULL,
    key           TEXT        NOT NULL,
    request_hash  TEXT        NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'COMPLETED',
    resource_id   UUID,
    response_code INT,
    response_body TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    PRIMARY KEY (scope, key),

    CONSTRAINT chk_idem_status CHECK (status IN ('COMPLETED', 'IN_PROGRESS'))
);

-- Sweeper: find expired ACTIVE reservations
CREATE INDEX idx_reservations_active_expires
    ON reservations (expires_at)
    WHERE status = 'ACTIVE';

-- Reconciler: find sagas with expired or released leases
CREATE INDEX idx_sagas_recoverable
    ON sagas (lease_until)
    WHERE state NOT IN ('COMPLETED', 'FAILED');

-- Reconciler: look up idempotency key by order_id
CREATE INDEX idx_idem_keys_resource
    ON idempotency_keys (resource_id)
    WHERE resource_id IS NOT NULL;
