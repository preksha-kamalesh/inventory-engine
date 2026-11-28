from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from app.config import Settings


async def configure_session(
    conn: AsyncConnection,
    settings: Settings,
    statement_timeout_ms: int | None = None,
) -> None:
    """Apply per-session safety timeouts using parameterized SQL."""
    stmt_ms = (
        statement_timeout_ms
        if statement_timeout_ms is not None
        else settings.db_statement_timeout_ms
    )
    await conn.execute(
        "SELECT "
        "set_config('lock_timeout', %s, false), "
        "set_config('statement_timeout', %s, false), "
        "set_config('idle_in_transaction_session_timeout', %s, false)",
        (
            f"{settings.db_lock_timeout_ms}ms",
            f"{stmt_ms}ms",
            f"{settings.db_idle_in_tx_timeout_ms}ms",
        ),
    )
    if not conn.autocommit:
        await conn.commit()


def create_request_pool(settings: Settings) -> AsyncConnectionPool:
    """Create the main request connection pool (max 15 per replica)."""

    async def _configure(conn: AsyncConnection) -> None:
        await configure_session(conn, settings)

    return AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        timeout=settings.db_pool_timeout_s,
        configure=_configure,
        check=AsyncConnectionPool.check_connection,
        open=False,
    )


def create_health_pool(settings: Settings) -> AsyncConnectionPool:
    """Create a dedicated pool for /healthz so checks never queue on request_pool."""

    async def _configure(conn: AsyncConnection) -> None:
        await configure_session(
            conn,
            settings,
            statement_timeout_ms=int(settings.db_health_pool_timeout_s * 1000),
        )

    return AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=1,
        max_size=settings.db_health_pool_max_size,
        timeout=settings.db_health_pool_timeout_s,
        configure=_configure,
        check=AsyncConnectionPool.check_connection,
        open=False,
    )
