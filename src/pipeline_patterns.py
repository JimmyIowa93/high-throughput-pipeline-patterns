from datetime import datetime
import uuid
import polars as pl
from pydantic import BaseModel, Field, field_validator
import redis


# =====================================================================
# 1. DOMAIN SCHEMAS & VALIDATION (Pydantic Layer)
# =====================================================================

class FinancialTransaction(BaseModel):
    """
    Validates incoming high-velocity streaming transaction telemetry.
    Ensures structural integrity before hitting in-memory or ledger states.
    """
    transaction_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    account_id: str = Field(..., min_length=8, max_length=32)
    amount: float = Field(..., gt=0.0)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    timestamp: datetime = Field(default_factory=datetime.utcnow)

    @field_validator('currency')
    @classmethod
    def validate_currency(cls, v: str) -> str:
        supported = {'USD', 'EUR', 'GBP', 'USDC'}
        if v not in supported:
            raise ValueError(f"Currency {v} is not supported by core ledger rails.")
        return v


# =====================================================================
# 2. DISTRIBUTED STATE & RATE LIMITING (Redis Layer)
# =====================================================================

class RedisTransactionGuard:
    """
    Handles distributed operational state management using Redis.
    Implements a sliding-window rate limiter to protect neobank endpoints
    and ensure idempotency boundaries.
    """

    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client

    def is_rate_limited(self, account_id: str, max_requests: int = 5, window_seconds: int = 60) -> bool:
        """
        Sliding-window rate limiting algorithm using a Redis sorted set (ZSET).
        Protects transaction ingestion nodes from burst telemetry overhead.
        """
        now = datetime.utcnow().timestamp()
        key = f"rate_limit:tx:{account_id}"
        clear_before = now - window_seconds

        pipeline = self.redis.pipeline()

        # 1. Remove timestamps older than the window
        pipeline.zremrangebyscore(key, 0, clear_before)
        # 2. Get total elements currently in the window
        pipeline.zcard(key)
        # 3. Add the current unique transaction attempt
        pipeline.zadd(key, {f"{now}:{uuid.uuid4()}": now})
        # 4. Set an expiration on the key to optimize memory cleanup
        pipeline.expire(key, window_seconds + 5)

        # Execute atomically
        _, current_request_count, _, _ = pipeline.execute()

        return current_request_count > max_requests


# =====================================================================
# 3. HIGH-THROUGHPUT COMPUTE ENGINE (Polars LazyFrame Layer)
# =====================================================================

class DiagnosticTransformationEngine:
    """
    Processes large-scale diagnostic telemetry datasets.
    Leverages Polars LazyFrames to construct an optimized query graph,
    bypassing JVM overhead and executing via multithreaded vectorized expressions.
    """

    @staticmethod
    def process_batch_analytics(lazy_df: pl.LazyFrame) -> pl.LazyFrame:
        """
        Defines a deterministic processing DAG for analytical transformations,
        aggregating high-velocity transaction payloads by account.
        """
        return (
            lazy_df
            # Filter out non-USD/USDC balances early to minimize memory footprint
            .filter(pl.col("currency").is_in(["USD", "USDC"]))

            # Create a localized execution node for risk windowing
            .with_columns([
                (pl.col("amount") * 100).alias("amount_cents"),
                pl.col("timestamp").dt.truncate("1h").alias("window_hourly")
            ])

            # Aggregate via Polars' expression engine (highly optimized C++ backbone)
            .group_by(["account_id", "window_hourly"])
            .agg([
                pl.len().alias("total_transactions_hourly"),
                pl.col("amount_cents").sum().alias("total_volume_cents"),
                pl.col("amount_cents").max().alias("peak_transaction_cents")
            ])

            # Sort behavior is lazily evaluated until explicit collection
            .sort("total_volume_cents", descending=True)
        )


# =====================================================================
# 4. ARCHITECTURAL DEMONSTRATION / ENTRYPOINT
# =====================================================================

if __name__ == "__main__":
    # Mocking out the execution flow for verification
    print("--- Initializing High-Throughput Architecture Blueprint ---")

    # 1. Showcase Pydantic structural validation
    try:
        valid_tx = FinancialTransaction(account_id="acc_runner_9901", amount=250.75, currency="USDC")
        print(f"[Schema Pass] Validated transaction payload: {valid_tx.transaction_id}")
    except Exception as e:
        print(f"[Schema Fail] Structural validation error: {e}")

    # 2. Showcase Polars LazyFrame construction (No compute occurs here)
    raw_data = [
        {"account_id": "acc_runner_9901", "amount": 100.0, "currency": "USD", "timestamp": datetime.utcnow()},
        {"account_id": "acc_runner_9901", "amount": 500.0, "currency": "USDC", "timestamp": datetime.utcnow()},
        {"account_id": "acc_alpha_0023", "amount": 1200.0, "currency": "GBP", "timestamp": datetime.utcnow()},
        # Will be filtered
    ]

    df_lazy = pl.DataFrame(raw_data).lazy()
    optimized_dag = DiagnosticTransformationEngine.process_batch_analytics(df_lazy)

    print("\n--- Optimized Polars Physical Execution Plan ---")
    print(optimized_dag.explain())  # Prints the structural query graph optimization

    # Real collection execution
    result_df = optimized_dag.collect()
    print("\n--- Final Materialized Analytics Output ---")
    print(result_df)