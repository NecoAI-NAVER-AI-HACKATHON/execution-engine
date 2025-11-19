# ---------------- Redis-based task state helpers (no DB) ----------------
import json
from datetime import datetime, timezone
import time
from typing import Any, Dict, List, Optional
import uuid

import redis.asyncio as aioredis

from .logger import logger
from ..configs.base import REDIS_DSN

redis: Optional[aioredis.Redis] = None


def init_redis():
    global redis
    redis = aioredis.from_url(REDIS_DSN, encoding="utf-8", decode_responses=True)


# task claim key to ensure only one worker executes a task
def task_claim_key(instance_id: str, node_name: str) -> str:
    return f"task_claim:{instance_id}:{node_name}"


# task metadata key to store status, attempts, payload, result, etc.
def task_meta_key(instance_id: str, node_name: str) -> str:
    return f"task_meta:{instance_id}:{node_name}"


def instance_meta_key(instance_id: str) -> str:
    return f"workflow_instance:{instance_id}"


async def claim_task_redis(
    instance_id: str, node_name: str, exec_id: str, ttl: int = 300
) -> bool:
    """
    Claim task atomically using Redis SET NX.
    - returns True if claim successful (we should execute), False otherwise.
    """
    key = task_claim_key(instance_id, node_name)
    # SET key value NX EX ttl
    res = await redis.set(key, exec_id, nx=True, ex=ttl)
    return bool(res)


# ---------- CONFIG: expected sources per merge node ----------
# For merge_node "merge_node": expect outputs from control_node and process_node_2
EXPECTED_SOURCES = {
    "merge_node": ["control_node", "process_node_2"],
    # add others...
}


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
    expected_sources: List[str],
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
        # print("Partials for", merge_node, "item", item_id, ":", partials)
        arrived = len(partials)
        expected_sources_list = expected_sources.get(merge_node, [])
        expected = len(expected_sources_list)

        # If expected == 0, nothing configured; you may skip or merge available
        if expected == 0:
            # nothing configured: do nothing or merge whatever present
            await release_lock(lkey, token)
            return

        if arrived >= expected:
            # Merge: pick partials corresponding to expected sources order
            ordered = [partials.get(s) for s in expected_sources if s in partials]
            # perform dict+dict merge
            dicts = [p for p in ordered if isinstance(p, dict)]
            merged = deep_merge_dicts(dicts) if dicts else ordered
            # payload = {
            #     "from_node": merge_node,
            #     "prev_result": merged,
            #     "merge_meta": {
            #         "have_all": True,
            #         "arrived": arrived,
            #         "expected": expected,
            #     },
            #     "item_id": item_id,
            # }
            # print("Merged payload for", merge_node, "item", item_id, ":", payload)
            # for tgt in downstreams:
            #     await enqueue_job(instance_id, tgt, payload)
            # cleanup keys
            await cleanup_keys(instance_id, merge_node, item_id)
            return (
                merged  # {"status": "merged", "arrived": arrived, "expected": expected}
            )
        else:
            # not ready yet
            await release_lock(lkey, token)
            # return {"status": "waiting", "arrived": arrived, "expected": expected}
            return None
    finally:
        # ensure lock released if still held
        try:
            await release_lock(lkey, token)
        except Exception:
            pass


async def release_claim(instance_id: str, node_name: str):
    # delete claim key (best-effort)
    key = task_claim_key(instance_id, node_name)
    await redis.delete(key)


async def init_task_meta(
    instance_id: str, node_name: str, payload: Dict[str, Any], exec_id: str
):
    """
    Initialize task metadata hash if not exists.
    Fields: status, attempts, exec_id, payload (json), result (json), updated_at
    Use HSETNX for attempts maybe, but easier to HSET only if not exist; here we do HSET always to ensure payload recorded.
    """
    key = task_meta_key(instance_id, node_name)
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
            "updated_at": str(datetime.now(timezone.utc).isoformat()),
        },
    )


async def set_task_success(
    instance_id: str, node_name: str, exec_id: str, result: Dict[str, Any]
):
    key = task_meta_key(instance_id, node_name)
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
            "updated_at": str(datetime.now(timezone.utc).isoformat()),
        },
    )


async def set_task_failed(
    instance_id: str, node_name: str, exec_id: str, last_error: str
):
    key = task_meta_key(instance_id, node_name)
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


async def get_task_meta(instance_id: str, node_name: str) -> Dict[str, Any]:
    key = task_meta_key(instance_id, node_name)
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
