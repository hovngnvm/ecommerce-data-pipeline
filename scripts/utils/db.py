import psycopg2
import psycopg2.extensions
from contextlib import contextmanager
from collections.abc import Iterator
from scripts.config.settings import settings

@contextmanager
def get_db_connection() -> Iterator[psycopg2.extensions.connection]:
    """Open a PostgreSQL connection and close it when the block exits."""
    conn = psycopg2.connect(
        host=settings.neon_db_host,
        user=settings.neon_db_user,
        password=settings.neon_db_password,
        database=settings.neon_db_name,
        port=settings.neon_db_port,
        sslmode="require"
    )
    try:
        yield conn
    finally:
        conn.close()

