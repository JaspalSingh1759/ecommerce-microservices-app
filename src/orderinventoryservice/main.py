import os
import time
import json
import logging
import asyncio
from typing import List, Optional
from fastapi import FastAPI, HTTPException, status, Depends
from pydantic import BaseModel, Field
import asyncpg
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("orderinventoryservice")

app = FastAPI(
    title="Order & Inventory PostgreSQL Microservice",
    description="Production-grade e-commerce microservice designed for Amazon RDS Multi-AZ DB Cluster failover & performance testing",
    version="1.0.0"
)

# ------------------------------------------------------------------------------
# Configuration from Environment
# ------------------------------------------------------------------------------
DB_WRITE_HOST = os.getenv("DB_WRITE_HOST", "localhost")
DB_READ_HOST = os.getenv("DB_READ_HOST", DB_WRITE_HOST)
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "ecommerce_orders")
DB_USER = os.getenv("DB_USER", "dbadmin")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password123")
DB_POOL_MIN = int(os.getenv("DB_POOL_MIN", "5"))
DB_POOL_MAX = int(os.getenv("DB_POOL_MAX", "25"))
DB_TIMEOUT_SEC = float(os.getenv("DB_TIMEOUT_SEC", "10.0"))

# ------------------------------------------------------------------------------
# Prometheus Metrics
# ------------------------------------------------------------------------------
HTTP_REQUESTS_TOTAL = Counter("http_requests_total", "Total HTTP requests", ["method", "endpoint", "status"])
DB_TRANSACTIONS_TOTAL = Counter("db_transactions_total", "Total DB transactions executed", ["type", "status"])
DB_FAILOVER_RETRIES_TOTAL = Counter("db_failover_retries_total", "Total retry attempts due to DB failover / disconnects")
DB_QUERY_DURATION_SECONDS = Histogram(
    "db_query_duration_seconds",
    "Time spent executing DB queries",
    ["query_type"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
)
DB_ACTIVE_CONNECTIONS = Gauge("db_active_connections", "Number of active pool connections in use", ["pool_type"])

# ------------------------------------------------------------------------------
# Global Connection Pools (Writer & Reader)
# ------------------------------------------------------------------------------
write_pool: Optional[asyncpg.Pool] = None
read_pool: Optional[asyncpg.Pool] = None

async def create_db_pool(host: str, name: str) -> asyncpg.Pool:
    logger.info(f"Initializing connection pool for {name} ({host}:{DB_PORT}/{DB_NAME})...")
    return await asyncpg.create_pool(
        host=host,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        min_size=DB_POOL_MIN,
        max_size=DB_POOL_MAX,
        command_timeout=DB_TIMEOUT_SEC,
        max_inactive_connection_lifetime=300.0,
        ssl="require",
        server_settings={
            "application_name": f"orderinventoryservice-{name}"
        }
    )

@app.on_event("startup")
async def startup():
    global write_pool, read_pool
    try:
        write_pool = await create_db_pool(DB_WRITE_HOST, "writer")
        read_pool = await create_db_pool(DB_READ_HOST, "reader")
        logger.info("Database pools initialized successfully.")

        # Run schema migration / seeding if tables do not exist
        schema_path = os.path.join(os.path.dirname(__file__), "schema.sql")
        if os.path.exists(schema_path):
            with open(schema_path, "r") as f:
                schema_sql = f.read()
            async with write_pool.acquire() as conn:
                logger.info("Running schema initialization...")
                await conn.execute(schema_sql)
                logger.info("Schema verified and seeded.")
    except Exception as e:
        logger.error(f"Failed to initialize database on startup: {e}")

@app.on_event("shutdown")
async def shutdown():
    global write_pool, read_pool
    if write_pool:
        await write_pool.close()
    if read_pool:
        await read_pool.close()
    logger.info("Database pools closed.")

# ------------------------------------------------------------------------------
# Resilient Transaction Execution with Retry & Exponential Backoff
# ------------------------------------------------------------------------------
async def execute_with_retry(operation, max_retries: int = 5, base_delay: float = 0.5):
    """Executes a DB operation with automatic retry during RDS failovers."""
    last_exception = None
    for attempt in range(1, max_retries + 1):
        try:
            return await operation()
        except (asyncpg.PostgresConnectionError,
                asyncpg.CannotConnectNowError,
                asyncpg.InterfaceError,
                asyncpg.AdminShutdownError,
                asyncpg.ReadOnlySQLTransactionError,
                OSError) as exc:
            last_exception = exc
            DB_FAILOVER_RETRIES_TOTAL.inc()
            delay = min(base_delay * (2 ** (attempt - 1)), 5.0)
            logger.warning(f"DB connection dropped or read-only during failover (attempt {attempt}/{max_retries}): {exc}. Retrying in {delay:.2f}s...")
            await asyncio.sleep(delay)
    logger.error(f"All {max_retries} retry attempts failed: {last_exception}")
    raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"Database failover in progress: {last_exception}")

# ------------------------------------------------------------------------------
# Data Models
# ------------------------------------------------------------------------------
class OrderItemCreate(BaseModel):
    product_id: str
    quantity: int = Field(gt=0)

class OrderCreateRequest(BaseModel):
    customer_id: str
    items: List[OrderItemCreate]
    shipping_address: dict

# ------------------------------------------------------------------------------
# Endpoints
# ------------------------------------------------------------------------------
@app.get("/healthz")
async def healthz():
    return {"status": "ok", "service": "orderinventoryservice"}

@app.get("/ready")
async def ready():
    """Readiness probe: validates live connectivity to PostgreSQL Primary."""
    if not write_pool:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="DB pool not initialized")
    try:
        async with write_pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            if val == 1:
                return {"status": "ready", "database": "connected"}
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(e))

@app.get("/api/v1/db-info")
async def db_info():
    """Returns real-time backend PostgreSQL node details, host IP, and standby status."""
    results = {}
    if write_pool:
        async with write_pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT 
                    inet_server_addr()::TEXT AS server_addr,
                    inet_server_port() AS server_port,
                    pg_is_in_recovery() AS is_standby,
                    current_database() AS database,
                    version() AS pg_version
            """)
            results["writer_node"] = dict(row)
    
    if read_pool:
        async with read_pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT 
                    inet_server_addr()::TEXT AS server_addr,
                    inet_server_port() AS server_port,
                    pg_is_in_recovery() AS is_standby,
                    current_database() AS database
            """)
            results["reader_node"] = dict(row)
    
    return results

@app.get("/api/v1/products")
async def get_products():
    """Reads product catalog from Reader endpoint to offload primary writer."""
    async def op():
        start = time.time()
        async with read_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT p.product_id, p.sku, p.name, p.description, p.price_cents, p.category, 
                       i.stock_quantity, i.reserved_quantity
                FROM products p
                LEFT JOIN inventory i ON p.product_id = i.product_id
                WHERE p.is_active = TRUE
                ORDER BY p.name ASC
            """)
            duration = time.time() - start
            DB_QUERY_DURATION_SECONDS.labels(query_type="read_products").observe(duration)
            return [dict(r) for r in rows]
    return await execute_with_retry(op)

@app.post("/api/v1/orders", status_code=status.HTTP_201_CREATED)
async def create_order(request: OrderCreateRequest):
    """Executes a full ACID transaction on the Primary DB / RDS Proxy."""
    async def op():
        start = time.time()
        async with write_pool.acquire() as conn:
            async with conn.transaction():
                # 1. Calculate order total and verify inventory
                total_cents = 0
                item_details = []
                for item in request.items:
                    prod = await conn.fetchrow(
                        "SELECT price_cents, name FROM products WHERE product_id = $1::uuid AND is_active = TRUE",
                        item.product_id
                    )
                    if not prod:
                        raise HTTPException(status_code=404, detail=f"Product {item.product_id} not found")

                    # Deduct inventory with optimistic row lock
                    inv = await conn.fetchrow(
                        "SELECT stock_quantity FROM inventory WHERE product_id = $1::uuid FOR UPDATE",
                        item.product_id
                    )
                    if not inv or inv["stock_quantity"] < item.quantity:
                        raise HTTPException(status_code=400, detail=f"Insufficient inventory for {prod['name']}")

                    await conn.execute(
                        "UPDATE inventory SET stock_quantity = stock_quantity - $1 WHERE product_id = $2::uuid",
                        item.quantity, item.product_id
                    )

                    subtotal = prod["price_cents"] * item.quantity
                    total_cents += subtotal
                    item_details.append({
                        "product_id": item.product_id,
                        "quantity": item.quantity,
                        "unit_price_cents": prod["price_cents"],
                        "subtotal_cents": subtotal
                    })

                # 2. Insert Order
                order_row = await conn.fetchrow("""
                    INSERT INTO orders (customer_id, status, total_amount_cents, shipping_address)
                    VALUES ($1::uuid, 'PAID', $2, $3::jsonb)
                    RETURNING order_id, status, total_amount_cents, created_at
                """, request.customer_id, total_cents, json.dumps(request.shipping_address))

                order_id = order_row["order_id"]

                # 3. Insert Order Items
                for detail in item_details:
                    await conn.execute("""
                        INSERT INTO order_items (order_id, product_id, quantity, unit_price_cents, subtotal_cents)
                        VALUES ($1::uuid, $2::uuid, $3, $4, $5)
                    """, order_id, detail["product_id"], detail["quantity"], detail["unit_price_cents"], detail["subtotal_cents"])

                # 4. Insert Audit Log
                await conn.execute("""
                    INSERT INTO audit_log (entity_type, entity_id, action, payload)
                    VALUES ('ORDER', $1::TEXT, 'ORDER_CREATED', $2::jsonb)
                """, str(order_id), json.dumps({"customer_id": request.customer_id, "total_cents": total_cents}))

                duration = time.time() - start
                DB_QUERY_DURATION_SECONDS.labels(query_type="create_order_tx").observe(duration)
                DB_TRANSACTIONS_TOTAL.labels(type="create_order", status="success").inc()

                return {
                    "order_id": str(order_id),
                    "status": order_row["status"],
                    "total_amount_cents": order_row["total_amount_cents"],
                    "created_at": str(order_row["created_at"])
                }

    return await execute_with_retry(op)

@app.post("/api/v1/chaos/transaction-burst")
async def transaction_burst(count: int = 50):
    """Generates continuous write load for stress testing and failover drills."""
    success_count = 0
    start_time = time.time()

    for i in range(count):
        async def write_op():
            async with write_pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO audit_log (entity_type, entity_id, action, payload)
                    VALUES ('CHAOS_LOAD', $1, 'BURST_TEST', $2::jsonb)
                """, f"burst-{int(time.time()*1000)}-{i}", json.dumps({"iteration": i, "timestamp": time.time()}))
        await execute_with_retry(write_op)
        success_count += 1

    total_time = time.time() - start_time
    return {
        "transactions_executed": success_count,
        "duration_seconds": round(total_time, 4),
        "tps": round(success_count / max(total_time, 0.001), 2)
    }

@app.get("/metrics")
async def metrics():
    """Exposes Prometheus metrics."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
