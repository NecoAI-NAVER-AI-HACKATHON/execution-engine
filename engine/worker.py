"""Worker class wrapper for the local worker implementation.

This module provides a `Worker` class which encapsulates the main loop
and job handling logic previously implemented as top-level functions in
`local_worker.py`. The class is designed to be a drop-in object that the
application can instantiate and run in-process or in tests.

The implementation keeps behaviour parity with `local_worker.py` but
groups related functions as instance methods.
"""

import asyncio
import json
import signal
import time
import uuid
from typing import Any, Dict, Optional

from engine.utils.base import load_workflow_from_database
from engine.helpers.database_client import PostgresClient
from engine.helpers.logger import logger
from engine.helpers import redis as helpers_redis
from engine.helpers.redis import (
    init_redis,
    claim_task_redis,
    init_task_meta,
    release_claim,
    task_meta_key,
    set_task_success,
    set_task_failed,
)

# from engine.helpers.redis_client import RedisClient
from engine.handlers import (
    handler_callapi,
    handler_datatransform,
    handler_if,
    handler_output,
    handler_trigger,
)
from engine.configs.base import (
    MAIN_QUEUE,
    PUBSUB_PREFIX,
    MAX_CONCURRENCY,
    BRPOP_TIMEOUT,
    DEFAULT_TASK_TIMEOUT,
    REDIS_DSN,
    POSTGRES_DSN,
)


class Worker:
    """Encapsulates the worker main loop and job handling.

    Example:
        w = Worker()
        w.run()
    """

    def __init__(self) -> None:
        self.shutdown = False
        self.sema = asyncio.Semaphore(MAX_CONCURRENCY)
        self.db_client = PostgresClient(dsn=POSTGRES_DSN)
        # self.redis_client = RedisClient(REDIS_DSN)

    async def publish_event(self, instance_id: str, event: Dict[str, Any]):
        channel = f"{PUBSUB_PREFIX}{instance_id}"
        payload = json.dumps({"ts": int(time.time()), **event}, default=str)
        try:
            await helpers_redis.redis.publish(channel, payload)
        except Exception:
            logger.exception("publish_event failed")

    async def enqueue_job(
        self,
        instance_id: str,
        node_name: str,
        payload: Dict[str, Any],
        wf_context: Optional[Dict[str, Any]] = None,
        item_id: Optional[str] = None,
        exec_id: Optional[str] = None,
    ):
        if exec_id is None:
            exec_id = str(uuid.uuid4())
        job = {
            "job_id": str(uuid.uuid4()),
            "instance_id": instance_id,
            "node_name": node_name,
            "payload": payload or {},
            "wf_context": wf_context or {},
            "is_trigger_job": False,
            "item_id": item_id,
            "exec_id": exec_id,
            "created_at": int(time.time()),
        }
        await init_task_meta(instance_id, job["job_id"], node_name, payload, exec_id)
        await helpers_redis.redis.lpush(MAIN_QUEUE, json.dumps(job))
        logger.info(
            "Enqueued job %s -> %s (exec_id=%s)", job["job_id"], node_name, exec_id
        )

    async def decide_and_enqueue_next(
        self,
        job: Dict[str, Any],
        result: Dict[str, Any],
    ):
        instance_id = job.get("instance_id")
        node_name = job.get("node_name")
        wf_context = job.get("wf_context") or {}
        item_id = job.get("item_id") or None
        payload = job.get("payload", {}) or {}
        connections_map = wf_context.get("connections_map") or {}
        downstreams = (connections_map or {}).get(node_name, [])
        logger.info(
            f"Downstreams: {downstreams} for job {job.get('job_id')}: node {node_name}"
        )

        if "chosen" in result and result.get("chosen"):
            chosen = result["chosen"]
            passed_result = result.get("passed_result", None)
            await self.enqueue_job(
                instance_id,
                chosen,
                {
                    "from_node": node_name,
                    "prev_result": passed_result,
                    "item_id": payload.get("item_id") or None,
                },
                wf_context=wf_context,
                item_id=item_id,
            )
            return

        if "children" in result and isinstance(result["children"], list):
            children = result["children"]
            for cp in children:
                downstreams = (connections_map or {}).get(node_name, [])
                generated_item_id = str(uuid.uuid4())
                for target in downstreams:
                    await self.enqueue_job(
                        instance_id,
                        target,
                        {"from_node": node_name, "prev_result": cp},
                        wf_context=wf_context,
                        item_id=generated_item_id,
                    )
            return

        for tgt in downstreams:
            await self.enqueue_job(
                instance_id,
                tgt,
                {
                    "from_node": node_name,
                    "prev_result": result,
                },
                wf_context=wf_context,
                item_id=item_id,
            )

    async def handle_job_raw(self, raw: str):
        job = json.loads(raw)
        job_id = job.get("job_id")
        instance_id = job.get("instance_id")
        node_name = job.get("node_name")
        item_id = job.get("item_id") or None
        exec_id = job.get("exec_id") or str(uuid.uuid4())
        wf_context = job.get("wf_context") or {}
        if wf_context:
            node_by_name = wf_context.get("node_by_name") or {}
            workflow_id = wf_context.get("workflow_id") or None
        payload = job.get("payload", {}) or {}
        node_def = node_by_name.get(node_name)
        if node_def:
            params = node_def.get("parameters", {}) or {}
            input_schema = node_def.get("inputSchema", {}) or {}
            output_schema = node_def.get("outputSchema", {}) or {}
            ntype = node_def.get("type")
            subtype = node_def.get("subtype")
            for k, v in params.items():
                payload.setdefault(k, v)
            payload["inputSchema"] = input_schema
            payload["outputSchema"] = output_schema
            # Update job payload
            job["payload"] = payload
        else:
            return

        claimed = await claim_task_redis(
            instance_id, job_id, node_name, exec_id, ttl=300
        )
        if not claimed:
            logger.info(
                "Claim failed for %s.%s; requeueing job", instance_id, node_name
            )
            try:
                await helpers_redis.redis.lpush(MAIN_QUEUE, raw)
            except Exception:
                logger.exception(
                    "Failed to requeue job after claim failure for %s.%s",
                    instance_id,
                    node_name,
                )
            return

        try:
            await helpers_redis.redis.hset(
                task_meta_key(instance_id, job_id, node_name),
                mapping={
                    "exec_id": exec_id,
                    "status": "running",
                    "payload": json.dumps(job.get("payload", {})),
                    "updated_at": str(time.time()),
                },
            )
        except Exception:
            logger.exception(
                "Failed to update task_meta exec_id for %s.%s", instance_id, node_name
            )

        async with self.sema:
            start_ts = time.time()
            try:
                if ntype == "ai-processing":
                    coro = handler_callapi(job, subtype)
                elif ntype == "data-transform":
                    coro = handler_datatransform(job, subtype)
                elif ntype == "control" and subtype == "if":
                    coro = handler_if(job)
                elif ntype == "output" and subtype == "mail-writer":
                    coro = handler_output(job, subtype)
                elif node_name == "EndNode":
                    coro = asyncio.sleep(0, result=payload.get("prev_result", {}))
                else:
                    coro = handler_trigger(job, subtype)

                timeout = float(payload.get("timeout", DEFAULT_TASK_TIMEOUT))
                result = await asyncio.wait_for(coro, timeout=timeout)
                if result is None:
                    raise ValueError("Handler returned None result; invalid")
                end_ts = time.time()
                duration = float(end_ts - start_ts)
                logger.info(
                    f"Result node {node_name} (instance_id: {instance_id}, job: {job_id}): {result}"
                )
                await set_task_success(
                    instance_id,
                    job_id,
                    node_name,
                    item_id,
                    exec_id,
                    result,
                    duration,
                    workflow_id,
                )
                is_merge_node = ntype == "data-transform" and subtype == "merge"
                # Only proceed for merge nodes when result is not None or a normal node
                if (is_merge_node and result is not None) or not is_merge_node:
                    await self.decide_and_enqueue_next(job, result)

            except asyncio.TimeoutError:
                await set_task_failed(
                    instance_id, job_id, node_name, exec_id, "timeout"
                )
                logger.error(
                    "Task timeout after %.1fs for %s.%s.%s",
                    float(time.time() - start_ts),
                    instance_id,
                    job_id,
                    node_name,
                )
                return
            except Exception as e:
                await set_task_failed(instance_id, job_id, node_name, exec_id, str(e))
                logger.error(
                    "Task error after %.1fs for %s.%s.%s: %s",
                    float(time.time() - start_ts),
                    instance_id,
                    job_id,
                    node_name,
                    str(e),
                )
                return
            finally:
                await release_claim(instance_id, job_id, node_name)

    async def main_loop(self):
        logger.info("Worker starting main loop")
        try:
            while not self.shutdown:
                try:
                    res = await helpers_redis.redis.brpop(
                        MAIN_QUEUE, timeout=BRPOP_TIMEOUT
                    )
                    if not res:
                        continue
                    _, raw = res
                    job = json.loads(raw)
                    workflow_id = job.get("workflow_id") or None
                    is_trigger_job = job.get("is_trigger_job") or False
                    if workflow_id and is_trigger_job:
                        wf_bundle = load_workflow_from_database(
                            self.db_client, workflow_id
                        )
                        workflow_def = wf_bundle["raw"]
                        node_by_name = wf_bundle["nodes"]
                        connections_map = wf_bundle["connections"]
                        sources_by_target = wf_bundle["sources_by_target"]
                        wf_context = {
                            "workflow_id": workflow_id,
                            "node_by_name": node_by_name,
                            "connections_map": connections_map,
                            "sources_by_target": sources_by_target,
                        }
                        job["wf_context"] = wf_context
                        job["is_trigger_job"] = False
                        logger.info(
                            "Loaded workflow '%s' with %d nodes",
                            workflow_def.get("name"),
                            len(node_by_name),
                        )
                        raw = json.dumps(job)
                    asyncio.create_task(self.handle_job_raw(raw))
                except Exception:
                    logger.exception("Error popping job")
                    await asyncio.sleep(1)
        finally:
            logger.info("Worker main loop stopped")

    def _signal_handler(self):
        self.shutdown = True
        logger.info("Shutdown signal received")

    def run(self):
        init_redis()
        signal.signal(signal.SIGTERM, lambda *_: self._signal_handler())
        signal.signal(signal.SIGINT, lambda *_: self._signal_handler())
        try:
            asyncio.run(self.main_loop())
        finally:
            logger.info("Worker exiting")
            if helpers_redis.redis:
                try:
                    asyncio.run(helpers_redis.redis.close())
                except Exception:
                    pass


if __name__ == "__main__":
    Worker().run()
