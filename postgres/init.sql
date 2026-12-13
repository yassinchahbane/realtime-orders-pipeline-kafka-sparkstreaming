CREATE TABLE IF NOT EXISTS orders_per_minute (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    total_orders BIGINT NOT NULL,
    total_revenue DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, window_end)
);

CREATE TABLE IF NOT EXISTS revenue_by_category (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    category VARCHAR(100) NOT NULL,
    order_count BIGINT NOT NULL,
    total_revenue DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, window_end, category)
);