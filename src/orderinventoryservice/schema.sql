-- ==============================================================================
-- Schema: E-Commerce Order & Inventory PostgreSQL Database
-- Supports Multi-AZ RDS testing, ACID transactions, Read/Write Splitting,
-- High-throughput indexing, and Audit Logging.
-- ==============================================================================

-- Enable Extensions for Performance & UUID Generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";

-- ------------------------------------------------------------------------------
-- Customers Table
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customers (
    customer_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    email VARCHAR(255) UNIQUE NOT NULL,
    full_name VARCHAR(128) NOT NULL,
    tier VARCHAR(32) DEFAULT 'STANDARD',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_customers_email ON customers(email);

-- ------------------------------------------------------------------------------
-- Products & Inventory Tables
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS products (
    product_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    sku VARCHAR(64) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    price_cents INT NOT NULL CHECK (price_cents >= 0),
    category VARCHAR(64) NOT NULL,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_products_sku ON products(sku);
CREATE INDEX IF NOT EXISTS idx_products_category ON products(category);

CREATE TABLE IF NOT EXISTS inventory (
    product_id UUID PRIMARY KEY REFERENCES products(product_id) ON DELETE CASCADE,
    stock_quantity INT NOT NULL DEFAULT 0 CHECK (stock_quantity >= 0),
    reserved_quantity INT NOT NULL DEFAULT 0 CHECK (reserved_quantity >= 0),
    low_stock_threshold INT DEFAULT 10,
    last_restocked_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    version INT NOT NULL DEFAULT 1 -- Optimistic locking
);

-- ------------------------------------------------------------------------------
-- Orders & Order Items Tables
-- ------------------------------------------------------------------------------
CREATE TYPE order_status_enum AS ENUM ('PENDING', 'PROCESSING', 'PAID', 'SHIPPED', 'CANCELLED', 'FAILED');

CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    customer_id UUID NOT NULL REFERENCES customers(customer_id),
    status order_status_enum NOT NULL DEFAULT 'PENDING',
    total_amount_cents INT NOT NULL CHECK (total_amount_cents >= 0),
    currency VARCHAR(3) DEFAULT 'USD',
    shipping_address JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at DESC);

CREATE TABLE IF NOT EXISTS order_items (
    item_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_id UUID NOT NULL REFERENCES products(product_id),
    quantity INT NOT NULL CHECK (quantity > 0),
    unit_price_cents INT NOT NULL CHECK (unit_price_cents >= 0),
    subtotal_cents INT NOT NULL CHECK (subtotal_cents >= 0)
);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items(order_id);

-- ------------------------------------------------------------------------------
-- Audit & Transaction Log (High-throughput writes for failover testing)
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_log (
    audit_id BIGSERIAL PRIMARY KEY,
    entity_type VARCHAR(64) NOT NULL,
    entity_id VARCHAR(64) NOT NULL,
    action VARCHAR(32) NOT NULL,
    payload JSONB,
    db_node_inet VARCHAR(64) DEFAULT inet_server_addr()::TEXT,
    db_node_port INT DEFAULT inet_server_port(),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_audit_log_created_at ON audit_log(created_at DESC);

-- ------------------------------------------------------------------------------
-- Seed Default Catalog & Benchmark Data
-- ------------------------------------------------------------------------------
INSERT INTO customers (customer_id, email, full_name, tier) VALUES
    ('a0000000-0000-0000-0000-000000000001', 'demo.user1@example.com', 'DevSecOps Demo User', 'VIP'),
    ('a0000000-0000-0000-0000-000000000002', 'test.shopper@example.com', 'Load Generator Shopper', 'STANDARD')
ON CONFLICT (email) DO NOTHING;

INSERT INTO products (product_id, sku, name, description, price_cents, category) VALUES
    ('b0000000-0000-0000-0000-000000000001', 'TECH-001', 'Cloud-Native Kubernetes Hoodie', '100% Cotton premium developer hoodie', 4999, 'Apparel'),
    ('b0000000-0000-0000-0000-000000000002', 'TECH-002', 'DevSecOps Mechanical Keyboard', 'RGB Hot-swappable tactile keyboard', 12999, 'Electronics'),
    ('b0000000-0000-0000-0000-000000000003', 'TECH-003', 'Multi-AZ Database Architecture Guide', 'Comprehensive guide to AWS RDS & Aurora', 2499, 'Books'),
    ('b0000000-0000-0000-0000-000000000004', 'TECH-004', 'High-Performance NVMe SSD 1TB', 'Ultra-fast read/write PCIe Gen4 storage', 8999, 'Hardware')
ON CONFLICT (sku) DO NOTHING;

INSERT INTO inventory (product_id, stock_quantity, reserved_quantity) VALUES
    ('b0000000-0000-0000-0000-000000000001', 5000, 0),
    ('b0000000-0000-0000-0000-000000000002', 2500, 0),
    ('b0000000-0000-0000-0000-000000000003', 10000, 0),
    ('b0000000-0000-0000-0000-000000000004', 1500, 0)
ON CONFLICT (product_id) DO NOTHING;
