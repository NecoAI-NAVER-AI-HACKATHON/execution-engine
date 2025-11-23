# Object-oriented wrapper for Redis-based task state helpers
# Provides RedisClient class with async methods ported from redis.py
import os
import json
import time
import uuid
import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import redis.asyncio as aioredis

from engine.helpers.logger import logger
from engine.configs.base import POSTGRES_DSN, REDIS_DSN
from engine.helpers.database_client import PostgresClient
from engine.utils.merge_dict import deep_merge_dicts


class RedisClient:
    """OOP wrapper for the legacy redis helpers.

    Usage:
        client = RedisClient()
        client.init_redis()
        client.init_db_client()  # optional

    Methods are async where Redis IO is required.
    """

    def __init__(self, dsn: Optional[str] = None):
        self._redis_dsn = dsn or REDIS_DSN
        self.redis: Optional[aioredis.Redis] = None
        self.task_log_file = Path(task_log_path)
        self._task_log_lock = asyncio.Lock()

        # DB client reused across writes
        self.db_client: Optional[PostgresClient] = None

    # ----------------- connections -----------------
    def init_redis(self) -> None:
        """Initialize the async redis client (non-async factory)."""
        self.redis = aioredis.from_url(
            self._redis_dsn, encoding="utf-8", decode_responses=True
        )

    def inject_db_client(self, db_client: PostgresClient) -> None:
        self.db_client = db_client

    def close_db_client(self) -> None:
        if self.db_client is None:
            return
        try:
            self.db_client.close()
        except Exception:
            logger.exception("close_db_client failed")
        finally:
            self.db_client = None

    async def close_redis(self) -> None:
        if not self.redis:
            return
        try:
            await self.redis.close()
        except Exception:
            logger.exception("redis close failed")
        finally:
            self.redis = None

    # ----------------- key helpers -----------------
    @staticmethod
    def task_claim_key(instance_id: str, job_id: str, node_name: str) -> str:
        return f"task_claim:{instance_id}:{job_id}:{node_name}"

    @staticmethod
    def task_meta_key(instance_id: str, job_id: str, node_name: str) -> str:
        return f"task_meta:{instance_id}:{job_id}:{node_name}"

    @staticmethod
    def instance_meta_key(instance_id: str) -> str:
        return f"workflow_instance:{instance_id}"

    @staticmethod
    def parts_key(instance_id: str, merge_node: str, item_id: str) -> str:
        return f"merge:parts:{instance_id}:{merge_node}:{item_id}"

    @staticmethod
    def lock_key(instance_id: str, merge_node: str, item_id: str) -> str:
        return f"merge:lock:{instance_id}:{merge_node}:{item_id}"

    @staticmethod
    def meta_key(instance_id: str, merge_node: str, item_id: str) -> str:
        return f"merge:meta:{instance_id}:{merge_node}:{item_id}"

    # ----------------- locking -----------------
    RELEASE_LOCK_LUA = """
    if redis.call("GET", KEYS[1]) == ARGV[1] then
        return redis.call("DEL", KEYS[1])
    else
        return 0
    end
    """

    async def acquire_lock(self, key: str, ttl: int = 30) -> Optional[str]:
        token = str(uuid.uuid4())
        if not self.redis:
            raise RuntimeError("redis client not initialized")
        ok = await self.redis.set(key, token, ex=ttl, nx=True)
        return token if ok else None

    async def release_lock(self, key: str, token: str) -> bool:
        if not self.redis:
            raise RuntimeError("redis client not initialized")
        res = await self.redis.eval(self.RELEASE_LOCK_LUA, 1, key, token)
        return res == 1

    # ----------------- task claim -----------------
    async def claim_task_redis(
        self,
        instance_id: str,
        job_id: str,
        node_name: str,
        exec_id: str,
        ttl: int = 300,
    ) -> bool:
        key = self.task_claim_key(instance_id, job_id, node_name)
        res = await self.redis.set(key, exec_id, nx=True, ex=ttl)  # type: ignore
        return bool(res)

    async def release_claim(
        self, instance_id: str, job_id: str, node_name: str
    ) -> None:
        key = self.task_claim_key(instance_id, job_id, node_name)
        await self.redis.delete(key)  # type: ignore

    # ----------------- partial storage -----------------
    async def store_partial_for_item(
        self,
        instance_id: str,
        merge_node: str,
        item_id: str,
        source_name: str,
        result: Dict[str, Any],
        ttl_seconds: int = 3600,
    ) -> None:
        pk = self.parts_key(instance_id, merge_node, item_id)
        await self.redis.hset(pk, source_name, json.dumps(result, ensure_ascii=False))  # type: ignore
        await self.redis.expire(pk, ttl_seconds)  # type: ignore
        await self.redis.hset(self.meta_key(instance_id, merge_node, item_id), f"arrival:{source_name}", str(time.time()))  # type: ignore
        await self.redis.expire(self.meta_key(instance_id, merge_node, item_id), ttl_seconds)  # type: ignore

    async def get_partials_for_item(
        self, instance_id: str, merge_node: str, item_id: str
    ) -> Dict[str, Any]:
        pk = self.parts_key(instance_id, merge_node, item_id)
        raw = await self.redis.hgetall(pk)  # type: ignore
        parsed: Dict[str, Any] = {}
        for k, v in raw.items():
            key = k.decode() if isinstance(k, bytes) else k
            try:
                parsed[key] = json.loads(v)
            except Exception:
                parsed[key] = v.decode() if isinstance(v, bytes) else v
        return parsed

    async def cleanup_keys(
        self, instance_id: str, merge_node: str, item_id: str
    ) -> None:
        await self.redis.delete(self.parts_key(instance_id, merge_node, item_id))  # type: ignore
        await self.redis.delete(self.meta_key(instance_id, merge_node, item_id))  # type: ignore

    async def try_merge_item(
        self,
        instance_id: str,
        merge_node: str,
        item_id: str,
        expected_sources_map: Optional[Dict[str, List[str]]] = None,
        lock_ttl: int = 30,
    ):
        lkey = self.lock_key(instance_id, merge_node, item_id)
        token = await self.acquire_lock(lkey, ttl=lock_ttl)
        if not token:
            # someone else is merging
            return None
        try:
            partials = await self.get_partials_for_item(
                instance_id, merge_node, item_id
            )
            arrived = len(partials)
            expected_map = (
                expected_sources_map if expected_sources_map is not None else {}
            )
            expected_list = expected_map.get(merge_node, [])
            expected = len(expected_list)
            if expected == 0:
                return None
            if arrived >= expected:
                ordered = [partials.get(s) for s in expected_list if s in partials]
                dicts = [p for p in ordered if isinstance(p, dict)]
                merged = deep_merge_dicts(dicts) if dicts else ordered
                await self.cleanup_keys(instance_id, merge_node, item_id)
                return merged
            return None
        finally:
            try:
                if token:
                    await self.release_lock(lkey, token)
            except Exception:
                pass

    # ----------------- task meta -----------------
    async def init_task_meta(
        self,
        instance_id: str,
        job_id: str,
        node_name: str,
        payload: Dict[str, Any],
        exec_id: str,
    ) -> None:
        key = self.task_meta_key(instance_id, job_id, node_name)
        await self.redis.hset(
            key,
            mapping={  # type: ignore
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
        self,
        instance_id: str,
        job_id: str,
        node_name: str,
        exec_id: str,
        result: Dict[str, Any],
        duration: float,
        workflow_id: str,
    ):
        key = self.task_meta_key(instance_id, job_id, node_name)
        # only update if exec_id matches (optimistic)
        cur_exec = await self.redis.hget(key, "exec_id")
        if cur_exec != exec_id:
            logger.warning(
                "exec_id mismatch on success set for %s.%s (cur=%s vs exec=%s)",
                instance_id,
                node_name,
                cur_exec,
                exec_id,
            )
        await self.redis.hset(
            key,
            mapping={
                "status": "success",
                "result": json.dumps(result),
                "duration": str(duration),
                "updated_at": str(datetime.now(timezone.utc).isoformat()),
            },
        )
        success_task = await self.get_task_meta(instance_id, job_id, node_name)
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
            asyncio.create_task(self._persist_task_log(task_log_record))
            # also persist to Postgres in background
            # asyncio.create_task(self._persist_task_log_db(task_log_record, workflow_id))
        except Exception:
            logger.exception("Failed to schedule task log persistence")

    async def set_task_failed(
        self,
        instance_id: str,
        job_id: str,
        node_name: str,
        exec_id: str,
        last_error: str,
    ) -> None:
        key = self.task_meta_key(instance_id, job_id, node_name)
        cur_exec = await self.redis.hget(key, "exec_id")  # type: ignore
        if cur_exec != exec_id:
            logger.warning(
                "exec_id mismatch on failed set for %s.%s", instance_id, node_name
            )
        await self.redis.hset(
            key,
            mapping={  # type: ignore
                "status": "failed",
                "last_error": last_error,
                "updated_at": str(datetime.now(timezone.utc).isoformat()),
            },
        )

    async def increment_attempts(self, instance_id: str, node_name: str) -> int:
        key = self.task_meta_key(instance_id, node_name)
        attempts = await self.redis.hincrby(key, "attempts", 1)  # type: ignore
        await self.redis.hset(key, "updated_at", str(datetime.now(timezone.utc).isoformat()))  # type: ignore
        return int(attempts or 0)

    async def get_task_meta(
        self, instance_id: str, job_id: str, node_name: str
    ) -> Dict[str, Any]:
        key = self.task_meta_key(instance_id, job_id, node_name)
        data = await self.redis.hgetall(key)  # type: ignore
        out: Dict[str, Any] = {}
        for k, v in data.items():
            if k in ("payload", "result"):
                try:
                    out[k] = json.loads(v) if v else None
                except Exception:
                    out[k] = v
            else:
                out[k] = v
        return out

    # ----------------- background persistence -----------------
    def _write_log_sync(self, serialized: str) -> None:
        try:
            self.task_log_file.parent.mkdir(parents=True, exist_ok=True)
            # open + read-modify-write to keep the file as a JSON list
            with self.task_log_file.open("a+", encoding="utf-8") as fh:
                fh.seek(0)
                current = fh.read()
                logs: List[Any] = []
                if current.strip():
                    try:
                        logs = json.loads(current)
                    except Exception:
                        # if file corrupted, start fresh
                        logs = []
                logs.append(json.loads(serialized))
                fh.seek(0)
                fh.truncate()
                fh.write(json.dumps(logs, ensure_ascii=False, default=str))
        except Exception:
            raise

    async def _persist_task_log(self, record: Dict[str, Any]) -> None:
        try:
            async with self._task_log_lock:
                serialized = json.dumps(record, ensure_ascii=False, default=str)
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, self._write_log_sync, serialized)
        except Exception:
            logger.exception("_persist_task_log failed")

    def _write_db_sync(
        self, record: Dict[str, Any], workflow_id: Optional[str] = None
    ) -> None:
        try:
            client = self.db_client or self.init_db_client()
            if client is None:
                logger.warning("No Postgres client available; skipping DB persistence")
                return
            instance_id = workflow_id or record.get("instance_id")
            if not instance_id:
                logger.warning("No instance_id in record; skipping DB persistence")
                return
            row = client.fetchone(
                "SELECT logs FROM system_execution WHERE id = %s;", (instance_id,)
            )
            current_logs = row[0] if row else None
            if isinstance(current_logs, (list, dict)):
                if isinstance(current_logs, dict):
                    new_logs = [current_logs, record]
                else:
                    new_logs = current_logs + [record]
                client.execute(
                    "UPDATE system_execution SET logs = %s::jsonb WHERE id = %s;",
                    (
                        json.dumps(new_logs, ensure_ascii=False, default=str),
                        instance_id,
                    ),
                )
            elif current_logs is None:
                client.execute(
                    "UPDATE system_execution SET logs = %s::jsonb WHERE id = %s;",
                    (
                        json.dumps([record], ensure_ascii=False, default=str),
                        instance_id,
                    ),
                )
            else:
                client.execute(
                    "UPDATE system_execution SET logs = COALESCE(logs::text, '') || %s WHERE id = %s;",
                    (
                        json.dumps(record, ensure_ascii=False, default=str) + "\n",
                        instance_id,
                    ),
                )
        except Exception:
            logger.exception("_write_db_sync failed")

    async def _persist_task_log_db(
        self, record: Dict[str, Any], workflow_id: Optional[str] = None
    ) -> None:
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._write_db_sync, record, workflow_id)
        except Exception:
            logger.exception("_persist_task_log_db failed")
