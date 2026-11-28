import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    payment_url: str
    replica_id: str
    db_pool_min_size: int
    db_pool_max_size: int
    db_pool_timeout_s: float
    db_health_pool_max_size: int
    db_health_pool_timeout_s: float
    db_lock_timeout_ms: int
    db_statement_timeout_ms: int
    db_idle_in_tx_timeout_ms: int
    reservation_ttl_s: int
    log_level: str


def load_settings() -> Settings:
    return Settings(
        database_url=os.environ.get(
            "DATABASE_URL",
            "postgresql://inventory:inventory@localhost:5432/inventory",
        ),
        payment_url=os.environ.get("PAYMENT_URL", "http://localhost:8001"),
        replica_id=os.environ.get("REPLICA_ID") or socket.gethostname(),
        db_pool_min_size=int(os.environ.get("DB_POOL_MIN_SIZE", "2")),
        db_pool_max_size=int(os.environ.get("DB_POOL_MAX_SIZE", "15")),
        db_pool_timeout_s=float(os.environ.get("DB_POOL_TIMEOUT_S", "30.0")),
        db_health_pool_max_size=int(os.environ.get("DB_HEALTH_POOL_MAX_SIZE", "2")),
        db_health_pool_timeout_s=float(os.environ.get("DB_HEALTH_POOL_TIMEOUT_S", "2.0")),
        db_lock_timeout_ms=int(os.environ.get("DB_LOCK_TIMEOUT_MS", "2000")),
        db_statement_timeout_ms=int(os.environ.get("DB_STATEMENT_TIMEOUT_MS", "5000")),
        db_idle_in_tx_timeout_ms=int(os.environ.get("DB_IDLE_IN_TX_TIMEOUT_MS", "5000")),
        reservation_ttl_s=int(os.environ.get("RESERVATION_TTL_S", "300")),
        log_level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    )
