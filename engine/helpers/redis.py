# ---------------- Redis-based task state helpers (no DB) ----------------
import json
from datetime import datetime, timezone
import time
from typing import Any, Dict, List, Optional
import uuid
import asyncio
import os
from dotenv import load_dotenv
from pathlib import Path

import redis.asyncio as aioredis

from engine.helpers.logger import logger
from engine.configs.base import REDIS_DSN
from engine.helpers.database_client import PostgresClient

load_dotenv()

redis: Optional[aioredis.Redis] = None

# Background task log file and lock
TASK_LOG_FILE = Path("task_logs.json")
_task_log_lock: asyncio.Lock = asyncio.Lock()

# Shared Postgres client (create once)
db_client: Optional[PostgresClient] = None


def init_db_client(
    dsn: Optional[str] = None, minconn: int = 1, maxconn: int = 5
) -> Optional[PostgresClient]:
    """Initialize and return a single PostgresClient used by background tasks.

    If `dsn` is not provided, build it from environment variables.
    Calling multiple times will return the same client instance.
    """
    global db_client
    if db_client is not None:
        return db_client

    if not dsn:
        HOST = os.getenv("DB_HOST")
        PORT = os.getenv("DB_PORT")
        USER = os.getenv("DB_USER")
        PASSWORD = os.getenv("DB_PASSWORD")
        ENGINE = os.getenv("DB_ENGINE")
        NAME = os.getenv("DB_NAME")
        if not (HOST and PORT and USER and PASSWORD and ENGINE and NAME):
            logger.warning("DB env incomplete; cannot init DB client")
            return None
        dsn = f"{ENGINE}://{USER}:{PASSWORD}@{HOST}:{PORT}/{NAME}"

    try:
        db_client = PostgresClient(dsn=dsn, minconn=minconn, maxconn=maxconn)
        return db_client
    except Exception:
        logger.exception("init_db_client failed")
        return None


def close_db_client() -> None:
    global db_client
    if db_client is None:
        return
    try:
        db_client.close()
    except Exception:
        logger.exception("close_db_client failed")
    finally:
        db_client = None


def init_redis():
    global redis
    redis = aioredis.from_url(REDIS_DSN, encoding="utf-8", decode_responses=True)


# task claim key to ensure only one worker executes a task
def task_claim_key(instance_id: str, job_id: str, node_name: str) -> str:
    return f"task_claim:{instance_id}:{job_id}:{node_name}"


# task metadata key to store status, attempts, payload, result, etc.
def task_meta_key(instance_id: str, job_id: str, node_name: str) -> str:
    return f"task_meta:{instance_id}:{job_id}:{node_name}"


def instance_meta_key(instance_id: str) -> str:
    return f"workflow_instance:{instance_id}"


async def claim_task_redis(
    instance_id: str, job_id: str, node_name: str, exec_id: str, ttl: int = 300
) -> bool:
    """
    Claim task atomically using Redis SET NX.
    - returns True if claim successful (we should execute), False otherwise.
    """
    key = task_claim_key(instance_id, job_id, node_name)
    # SET key value NX EX ttl
    res = await redis.set(key, exec_id, nx=True, ex=ttl)
    return bool(res)


# ---------- CONFIG: expected sources per merge node ----------


# ---------- Redis key helpers ----------
def parts_key(instance_id: str, merge_node: str, item_id: str) -> str:
    return f"merge:parts:{instance_id}:{merge_node}:{item_id}"


def lock_key(instance_id: str, merge_node: str, item_id: str) -> str:
    return f"merge:lock:{instance_id}:{merge_node}:{item_id}"


def meta_key(instance_id: str, merge_node: str, item_id: str) -> str:
    return f"merge:meta:{instance_id}:{merge_node}:{item_id}"


async def cleanup_keys(instance_id: str, merge_node: str, item_id: str):
    await redis.delete(parts_key(instance_id, merge_node, item_id))
    await redis.delete(meta_key(instance_id, merge_node, item_id))
    # await redis.delete(lock_key(instance_id, merge_node, item_id))


# ---------- Lock helpers (token + Lua release) ----------
RELEASE_LOCK_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
"""


async def acquire_lock(key: str, ttl: int = 30) -> Optional[str]:
    token = str(uuid.uuid4())
    ok = await redis.set(key, token, ex=ttl, nx=True)
    return token if ok else None


async def release_lock(key: str, token: str) -> bool:
    res = await redis.eval(RELEASE_LOCK_LUA, 1, key, token)
    return res == 1


# ---------- Store partial (idempotent) ----------
async def store_partial_for_item(
    instance_id: str,
    merge_node: str,
    item_id: str,
    source_name: str,
    result: Dict[str, Any],
    ttl_seconds: int = 3600,
):
    pk = parts_key(instance_id, merge_node, item_id)
    # HSET field=source_name => JSON(result)
    # print("Storing partial:", pk, source_name, result)
    await redis.hset(pk, source_name, json.dumps(result, ensure_ascii=False))
    await redis.expire(pk, ttl_seconds)
    # meta arrival time (optional)
    await redis.hset(
        meta_key(instance_id, merge_node, item_id),
        f"arrival:{source_name}",
        str(time.time()),
    )
    await redis.expire(meta_key(instance_id, merge_node, item_id), ttl_seconds)


# ---------- Read partials ----------
async def get_partials_for_item(
    instance_id: str, merge_node: str, item_id: str
) -> Dict[str, Any]:
    pk = parts_key(instance_id, merge_node, item_id)
    raw = await redis.hgetall(pk)  # bytes->bytes
    parsed = {}
    for k, v in raw.items():
        key = k.decode() if isinstance(k, bytes) else k
        try:
            parsed[key] = json.loads(v)
        except Exception:
            parsed[key] = v.decode() if isinstance(v, bytes) else v
    return parsed


# ---------- Deep merge utility (merge dict+dict) ----------
def deep_merge_dicts(dicts: List[Dict[str, Any]]) -> Dict[str, Any]:
    def _merge(a, b):
        if isinstance(a, dict) and isinstance(b, dict):
            out = dict(a)
            for k, v in b.items():
                if k in out:
                    out[k] = _merge(out[k], v)
                else:
                    out[k] = v
            return out
        # fallback for lists/scalars: create list of values
        if isinstance(a, list) and isinstance(b, list):
            return a + b
        if a == b:
            return a
        return [a, b]

    if not dicts:
        return {}
    merged = dicts[0]
    for d in dicts[1:]:
        merged = _merge(merged, d)
    return merged


# ---------- Merge-check and act ----------
async def try_merge_item(
    instance_id: str,
    merge_node: str,
    item_id: str,
    expected_sources_map: Optional[Dict[str, List[str]]] = None,
    # downstreams: List[str],
    lock_ttl: int = 30,
):
    """
    Called whenever a partial arrives for (instance, merge_node, item_id).
    It will try to acquire lock, then if arrived >= expected do merge and enqueue.
    """
    lkey = lock_key(instance_id, merge_node, item_id)
    token = await acquire_lock(lkey, ttl=lock_ttl)
    if not token:
        # someone else is merging; exit (or optionally wait/retry)
        print("Lock not acquired for", lkey)
        return

    try:
        partials = await get_partials_for_item(instance_id, merge_node, item_id)
        arrived = len(partials)

        # expected_sources_map can be provided by the caller (useful for tests)
        # otherwise fall back to module-level EXPECTED_SOURCES mapping
        expected_map = expected_sources_map if expected_sources_map is not None else {}
        expected_list = expected_map.get(merge_node, [])
        expected = len(expected_list)

        # If expected == 0, nothing configured -> skip merging
        if expected == 0:
            return None

        if arrived >= expected:
            # Merge using the expected sources order so merged result is deterministic
            ordered = [partials.get(s) for s in expected_list if s in partials]
            # perform dict+dict merge
            dicts = [p for p in ordered if isinstance(p, dict)]
            merged = deep_merge_dicts(dicts) if dicts else ordered
            # cleanup keys after successful merge
            await cleanup_keys(instance_id, merge_node, item_id)
            return merged

        # not ready yet
        return None
    finally:
        # ensure lock released if still held
        try:
            if token:
                await release_lock(lkey, token)
        except Exception:
            pass


async def release_claim(instance_id: str, job_id: str, node_name: str):
    # delete claim key (best-effort)
    key = task_claim_key(instance_id, job_id, node_name)
    await redis.delete(key)


async def init_task_meta(
    instance_id: str, job_id: str, node_name: str, payload: Dict[str, Any], exec_id: str
):
    """
    Initialize task metadata hash if not exists.
    Fields: status, attempts, exec_id, payload (json), result (json), updated_at
    Use HSETNX for attempts maybe, but easier to HSET only if not exist; here we do HSET always to ensure payload recorded.
    """
    key = task_meta_key(instance_id, job_id, node_name)
    # Do not unconditionally overwrite exec_id here. exec_id should reflect the
    # actual running execution and thus will be set when a worker successfully
    # claims the task. Keep other metadata fields initialized or updated.
    await redis.hset(
        key,
        mapping={
            "status": "pending",
            "attempts": "0",
            "payload": json.dumps(payload),
            "result": "",
            "duration": "0",
            "exec_id": exec_id,
            "updated_at": str(datetime.now(timezone.utc).isoformat()),
        },
    )


async def set_task_success(
    instance_id: str,
    job_id: str,
    node_name: str,
    exec_id: str,
    result: Dict[str, Any],
    duration: float,
    workflow_id: str,
):
    key = task_meta_key(instance_id, job_id, node_name)
    # only update if exec_id matches (optimistic)
    cur_exec = await redis.hget(key, "exec_id")
    if cur_exec != exec_id:
        logger.warning(
            "exec_id mismatch on success set for %s.%s (cur=%s vs exec=%s)",
            instance_id,
            node_name,
            cur_exec,
            exec_id,
        )
    await redis.hset(
        key,
        mapping={
            "status": "success",
            "result": json.dumps(result),
            "duration": str(duration),
            "updated_at": str(datetime.now(timezone.utc).isoformat()),
        },
    )
    success_task = await get_task_meta(instance_id, job_id, node_name)
    # get instance id, job id, node name from key of success_task
    splited = key.split(":")
    instance_id = splited[1]
    job_id = splited[2]
    node_name = splited[3]
    # get item_id in payload if exists
    payload = success_task.get("payload") or {}
    if payload:
        item_id = payload.get("item_id") or ""
    task_log_record = {
        "instance_id": instance_id,
        "job_id": job_id,
        "node_name": node_name,
        "item_id": item_id,
    }
    for k, v in success_task.items():
        task_log_record[k] = v
    # create background task to log success_task to persistent storage
    logger.info(f"Task success recorded")
    # persist record in background (non-blocking)
    try:
        asyncio.create_task(_persist_task_log(task_log_record))
        # also persist to Postgres in background
        # asyncio.create_task(_persist_task_log_db(task_log_record, workflow_id))
    except Exception:
        logger.exception("Failed to schedule task log persistence")


def _write_log_sync(serialized: str) -> None:
    # ensure parent dir exists
    try:
        # read current logs as list of records, then append new record and write back
        TASK_LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
        with TASK_LOG_FILE.open("a+", encoding="utf-8") as fh:
            fh.seek(0)
            current_log = fh.read()
            # parse current log as list
            logs = []
            if current_log.strip():
                logs = json.loads(current_log)
            logs.append(json.loads(serialized))
            fh.seek(0)
            fh.truncate()
            fh.write(json.dumps(logs, ensure_ascii=False, default=str))
    except Exception:
        # nothing we can do synchronously; let async wrapper log
        raise


async def _persist_task_log(record: Dict[str, Any]) -> None:
    """Persist a task log record to `task_logs.json` in background.

    Uses a small asyncio.Lock to avoid concurrent file writes and offloads
    blocking IO to the default threadpool via run_in_executor.
    """
    try:
        async with _task_log_lock:
            serialized = json.dumps(record, ensure_ascii=False, default=str)
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, _write_log_sync, serialized)
    except Exception:
        logger.exception("_persist_task_log failed")


def _write_db_sync(record: Dict[str, Any], workflow_id: str) -> None:
    """Blocking DB write: append the record to `system_execution.logs` for instance id.

    Tries to treat `logs` as `jsonb` array (preferred). If that fails, fall back to
    appending a newline-delimited JSON string to a text `logs` column.
    """
    try:
        # build DSN from environment variables (same convention used elsewhere)
        HOST = os.getenv("DB_HOST")
        PORT = os.getenv("DB_PORT")
        USER = os.getenv("DB_USER")
        PASSWORD = os.getenv("DB_PASSWORD")
        ENGINE = os.getenv("DB_ENGINE")
        NAME = os.getenv("DB_NAME")
        DSN = f"{ENGINE}://{USER}:{PASSWORD}@{HOST}:{PORT}/{NAME}"
        if not DSN:
            logger.warning("No DB DSN available; skipping DB persistence")
            return

        # reuse a single Postgres client (create if necessary)
        client = db_client or init_db_client()
        if client is None:
            logger.warning("No Postgres client available; skipping DB persistence")
            return

        instance_id = workflow_id or record.get("instance_id")
        if not instance_id:
            logger.warning("No instance_id in record; skipping DB persistence")
            return

        # Read current logs value first to decide how to append safely
        try:
            row = client.fetchone(
                "SELECT logs FROM system_execution WHERE id = %s;",
                (instance_id,),
            )
        except Exception:
            logger.exception("Failed to read current logs; aborting DB persist")
            return

        current_logs = row[0] if row else None

        # If current_logs is a Python list/dict (driver decoded jsonb), append in Python
        if isinstance(current_logs, (list, dict)):
            # Ensure we have a list to append to
            if isinstance(current_logs, dict):
                new_logs = [current_logs, record]
            else:
                new_logs = current_logs + [record]
            client.execute(
                "UPDATE system_execution SET logs = %s::jsonb WHERE id = %s;",
                (json.dumps(new_logs, ensure_ascii=False, default=str), instance_id),
            )
        elif current_logs is None:
            # No logs yet; create a JSONB array with the record
            client.execute(
                "UPDATE system_execution SET logs = %s::jsonb WHERE id = %s;",
                (json.dumps([record], ensure_ascii=False, default=str), instance_id),
            )
        else:
            # Fallback: treat logs as text and append a newline-delimited JSON record
            client.execute(
                "UPDATE system_execution SET logs = COALESCE(logs::text, '') || %s WHERE id = %s;",
                (
                    json.dumps(record, ensure_ascii=False, default=str) + "\n",
                    instance_id,
                ),
            )
            # log with red color
        print(f"\033[91mAppended log record as text fallback for {instance_id}\033[0m")
    except Exception:
        logger.exception("_write_db_sync failed")


async def _persist_task_log_db(record: Dict[str, Any], workflow_id: str) -> None:
    """Async wrapper that offloads DB writes to the default threadpool."""
    try:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, _write_db_sync, record, workflow_id)
    except Exception:
        logger.exception("_persist_task_log_db failed")


async def set_task_failed(
    instance_id: str, job_id: str, node_name: str, exec_id: str, last_error: str
):
    key = task_meta_key(instance_id, job_id, node_name)
    cur_exec = await redis.hget(key, "exec_id")
    if cur_exec != exec_id:
        logger.warning(
            "exec_id mismatch on failed set for %s.%s", instance_id, node_name
        )
    await redis.hset(
        key,
        mapping={
            "status": "failed",
            "last_error": last_error,
            "updated_at": str(datetime.now(timezone.utc).isoformat()),
        },
    )


async def increment_attempts(instance_id: str, node_name: str) -> int:
    key = task_meta_key(instance_id, node_name)
    attempts = await redis.hincrby(key, "attempts", 1)
    await redis.hset(key, "updated_at", str(datetime.now(timezone.utc).isoformat()))
    return int(attempts or 0)


async def get_task_meta(
    instance_id: str, job_id: str, node_name: str
) -> Dict[str, Any]:
    key = task_meta_key(instance_id, job_id, node_name)
    data = await redis.hgetall(key)
    # convert fields
    out = {}
    for k, v in data.items():
        if k in ("payload", "result"):
            try:
                out[k] = json.loads(v) if v else None
            except Exception:
                out[k] = v
        else:
            out[k] = v
    return out
