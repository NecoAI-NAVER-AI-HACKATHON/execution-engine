"""Postgres client helper with optional psycopg/psycopg2 support.

This module provides a light-weight `PostgresClient` wrapper that
supports connection pooling and convenience methods for executing
queries. It tries to use `psycopg` (psycopg3) first and falls back to
`psycopg2` if needed so the code works in environments using either
library.

Usage example (edit DSN as needed):
                                                                from engine.helpers.database_client import PostgresClient
                                                                client = PostgresClient(dsn="postgresql://user:pass@localhost:5432/dbname")
                                                                with client.transaction() as cur:
                                                                                                                                cur.execute("SELECT 1")
                                                                                                                                print(cur.fetchone())

The client exposes `execute`, `fetchone`, `fetchall`, `executemany`,
and a context manager `transaction()`.
"""

from __future__ import annotations

from contextlib import contextmanager
import json
from typing import Any, Dict, Iterable, List, Optional, Tuple

_HAS_PSYCOPG = False
_HAS_PSYCOPG2 = False

try:
    import psycopg  # type: ignore
    from psycopg_pool import ConnectionPool  # type: ignore

    _HAS_PSYCOPG = True
except Exception:
    try:
        import psycopg2  # type: ignore
        from psycopg2 import pool as _psycopg2_pool  # type: ignore

        _HAS_PSYCOPG2 = True
    except Exception:
        raise ImportError(
            "Either 'psycopg' (psycopg3) or 'psycopg2' must be installed to use PostgresClient."
        )


class PostgresClient:
    """A small Postgres client with pooling and convenience helpers.

    Parameters
    - dsn: full DSN string (preferred)
    - minconn, maxconn: pool sizes (when using psycopg2)
    - kwargs: connection params used to build a DSN when `dsn` not provided
    """

    def __init__(
        self,
        dsn: Optional[str] = None,
        minconn: int = 1,
        maxconn: int = 5,
        **kwargs: Any,
    ) -> None:
        self._dsn = dsn
        self._minconn = minconn
        self._maxconn = maxconn
        self._conn_kwargs = kwargs

        if _HAS_PSYCOPG:
            conninfo = dsn or self._build_conninfo(kwargs)
            self._pool = ConnectionPool(
                conninfo=conninfo, min_size=minconn, max_size=maxconn
            )
            self._mode = "psycopg"
        else:
            conn = dsn or self._build_conninfo(kwargs)
            self._pool = _psycopg2_pool.SimpleConnectionPool(minconn, maxconn, conn)
            self._mode = "psycopg2"

    def _build_conninfo(self, params: Dict[str, Any]) -> str:
        if not params:
            return ""
        parts: List[str] = []
        for k, v in params.items():
            parts.append(f"{k}={v}")
        return " ".join(parts)

    def close(self) -> None:
        """Close the underlying pool and release resources."""
        if self._mode == "psycopg":
            try:
                self._pool.close()
            except Exception:
                pass
        else:
            try:
                self._pool.closeall()
            except Exception:
                pass

    @contextmanager
    def transaction(self):
        """Context manager yielding a cursor inside a transaction.

        Example:
                                                                        with client.transaction() as cur:
                                                                                                                                        cur.execute(...)
        """
        if self._mode == "psycopg":
            with self._pool.connection() as conn:
                with conn.cursor() as cur:
                    try:
                        yield cur
                        conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
        else:
            conn = self._pool.getconn()
            try:
                cur = conn.cursor()
                try:
                    yield cur
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                finally:
                    cur.close()
            finally:
                self._pool.putconn(conn)

    def execute(self, query: str, params: Optional[Iterable[Any]] = None) -> int:
        """Execute a statement and return affected row count."""
        if self._mode == "psycopg":
            with self._pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    return cur.rowcount or 0
        else:
            conn = self._pool.getconn()
            try:
                cur = conn.cursor()
                try:
                    cur.execute(query, params)
                    conn.commit()
                    return cur.rowcount or 0
                finally:
                    cur.close()
            finally:
                self._pool.putconn(conn)

    def fetchone(
        self, query: str, params: Optional[Iterable[Any]] = None
    ) -> Optional[Tuple[Any, ...]]:
        """Execute a query and return a single row or None."""
        if self._mode == "psycopg":
            with self._pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    return cur.fetchone()
        else:
            conn = self._pool.getconn()
            try:
                cur = conn.cursor()
                try:
                    cur.execute(query, params)
                    return cur.fetchone()
                finally:
                    cur.close()
            finally:
                self._pool.putconn(conn)

    def fetchall(
        self, query: str, params: Optional[Iterable[Any]] = None
    ) -> List[Tuple[Any, ...]]:
        """Execute a query and return all rows as a list of tuples."""
        if self._mode == "psycopg":
            with self._pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    return cur.fetchall()
        else:
            conn = self._pool.getconn()
            try:
                cur = conn.cursor()
                try:
                    cur.execute(query, params)
                    return cur.fetchall()
                finally:
                    cur.close()
            finally:
                self._pool.putconn(conn)

    def executemany(self, query: str, params_list: Iterable[Iterable[Any]]) -> int:
        """Execute the same statement for multiple parameter sets."""
        if self._mode == "psycopg":
            with self._pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.executemany(query, params_list)
                    return cur.rowcount or 0
        else:
            conn = self._pool.getconn()
            try:
                cur = conn.cursor()
                try:
                    cur.executemany(query, params_list)
                    conn.commit()
                    return cur.rowcount or 0
                finally:
                    cur.close()
            finally:
                self._pool.putconn(conn)


# if __name__ == "__main__":
#     # Minimal demonstration (edit DSN to match your local environment)
#     import os
#     from dotenv import load_dotenv

#     load_dotenv()

#     '''
# 	os.getenv vs os.environ.get:
# 	os.getenv is a method provided by the os module to get an environment variable's value.
# 	os.environ.get is a method to get an environment variable's value from the os.environ dictionary.
# 	Both are used to access environment variables, but os.getenv is a bit more concise and is the preferred way in most cases.
# 	'''
#     HOST = os.getenv("DB_HOST")
#     PORT = os.getenv("DB_PORT")
#     USER = os.getenv("DB_USER")
#     PASSWORD = os.getenv("DB_PASSWORD")
#     ENGINE = os.getenv("DB_ENGINE")
#     NAME = os.getenv("DB_NAME")
#     DSN = f"{ENGINE}://{USER}:{PASSWORD}@{HOST}:{PORT}/{NAME}"
#     if not DSN:
#         print(
#             "No DSN provided via NECO_DB_DSN environment variable; example will exit."
#         )
#     else:
#         client = PostgresClient(dsn=DSN)
#         try:
#             print("Testing connection: fetching version...")
#             version = client.fetchone("SELECT version();")
#             print("Postgres version:", version)
#             print("Select all from table systems")
#             rows = client.fetchall("SELECT * FROM systems;")
#             for row in rows:
#                 print(row)
#             systemid = "ab9d7305-d11a-419e-8216-f1727534adb7"
#             print(
#                 f"Select column system_json in table system_execution by id={systemid}"
#             )
#             system = client.fetchone(
#                 "SELECT system_json FROM system_execution WHERE id = %s;", (systemid,)
#             )
#         finally:
#             client.close()
