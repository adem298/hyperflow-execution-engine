CREATE TABLE IF NOT EXISTS transactions (
    id SERIAL PRIMARY KEY,
    tx_hash VARCHAR(66) NOT NULL UNIQUE,
    order_id VARCHAR(64),
    from_address VARCHAR(42) NOT NULL,
    to_address VARCHAR(42) NOT NULL,
    value NUMERIC,
    gas_used NUMERIC,
    gas_price NUMERIC,
    nonce INTEGER NOT NULL,
    status VARCHAR(20) NOT NULL,
    block_number BIGINT,
    submitted_at TIMESTAMPTZ NOT NULL,
    confirmed_at TIMESTAMPTZ,
    retry_count INTEGER DEFAULT 0,
    error TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_transactions_status ON transactions(status);
CREATE INDEX idx_transactions_order_id ON transactions(order_id);
CREATE INDEX idx_transactions_block_number ON transactions(block_number);
CREATE INDEX idx_transactions_submitted_at ON transactions(submitted_at);

CREATE TABLE IF NOT EXISTS execution_results (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL UNIQUE,
    asset VARCHAR(20) NOT NULL,
    side VARCHAR(4) NOT NULL,
    order_type VARCHAR(10) NOT NULL,
    requested_size NUMERIC NOT NULL,
    filled_size NUMERIC,
    effective_price NUMERIC,
    slippage_bps NUMERIC,
    tx_hash VARCHAR(66),
    status VARCHAR(20) NOT NULL,
    latency_ms NUMERIC NOT NULL,
    retry_count INTEGER DEFAULT 0,
    error TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_execution_results_asset ON execution_results(asset);
CREATE INDEX idx_execution_results_status ON execution_results(status);
CREATE INDEX idx_execution_results_created_at ON execution_results(created_at);

CREATE TABLE IF NOT EXISTS block_events (
    id SERIAL PRIMARY KEY,
    block_number BIGINT NOT NULL,
    block_hash VARCHAR(66) NOT NULL,
    parent_hash VARCHAR(66) NOT NULL,
    timestamp BIGINT NOT NULL,
    gas_used NUMERIC,
    base_fee NUMERIC,
    tx_count INTEGER,
    processing_latency_ms NUMERIC,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_block_events_number ON block_events(block_number);
CREATE INDEX idx_block_events_timestamp ON block_events(timestamp);

CREATE TABLE IF NOT EXISTS system_events (
    id SERIAL PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    source VARCHAR(50) NOT NULL,
    data JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_system_events_type ON system_events(event_type);
CREATE INDEX idx_system_events_created_at ON system_events(created_at);