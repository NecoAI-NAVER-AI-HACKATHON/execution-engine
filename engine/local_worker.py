# worker.py
"""
Worker chạy dựa trên workflow JSON (file) và Redis (queue + state).
- Load workflow từ /mnt/data/workflow.json
- Redis keys:
  - queue:main (list) : ready jobs
  - queue:delayed (zset): delayed jobs (score = ready_at ts)
  - queue:dlq (list): dead-letter jobs
  - task_claim:{instance_id}:{node_name} : claim key (SET NX) with value exec_id
  - task_meta:{instance_id}:{node_name} : hash storing metadata (status, attempts, exec_id, result JSON)
  - workflow_instances:{instance_id} : hash storing instance-level input/ctx (optional)
  - pubsub channel workflow:{instance_id}
"""
import asyncio
import json
import signal
import time
import uuid
import random
from typing import Any, Dict, List, Optional

from .utils.base import load_workflow_from_database

from .helpers.logger import logger
from .helpers import redis as helpers_redis
from .helpers.redis import (
    init_redis,
    claim_task_redis,
    init_task_meta,
    release_claim,
    task_meta_key,
    increment_attempts,
    set_task_success,
    set_task_failed,
)
from .handlers.base import (
    handler_callapi,
    handler_datatransform,
    handler_if,
    handler_email,
    handler_trigger,
)
from .configs.base import (
    WORKFLOW_FILE,
    MAIN_QUEUE,
    DELAYED_ZSET,
    DLQ,
    PUBSUB_PREFIX,
    MAX_CONCURRENCY,
    DELAYED_CHECK_INTERVAL,
    BRPOP_TIMEOUT,
    BASE_BACKOFF_SECONDS,
    MAX_BACKOFF_SECONDS,
    DEFAULT_TASK_TIMEOUT,
)

# ---------------- Globals ----------------
# WORKFLOW_DEF: Dict[str, Any] = {}  # loaded workflow JSON
# NODE_BY_NAME: Dict[str, Dict[str, Any]] = {}
# CONNECTIONS_MAP: Dict[str, List[str]] = (
#     {}
# )  # node_name -> list of downstream nodes (main path)
# RESULT_BY_NODE_NAME: Dict[str, Any] = {}  # optional cache of last results per node
SHUTDOWN = False
sema = asyncio.Semaphore(MAX_CONCURRENCY)


# ---------------- Utility ----------------
def compute_backoff(attempts: int) -> float:
    backoff = BASE_BACKOFF_SECONDS * (2 ** (attempts - 1))
    backoff = min(backoff, MAX_BACKOFF_SECONDS)
    jitter = random.uniform(0, backoff * 0.1)
    return backoff + jitter


# Hàm này dùng để xuất bản sự kiện lên kênh pubsub của Redis
# Sau đó các thành phần khác (như giao diện người dùng) có thể lắng nghe các sự kiện này để cập nhật trạng thái thời gian thực.
async def publish_event(instance_id: str, event: Dict[str, Any]):
    channel = f"{PUBSUB_PREFIX}{instance_id}"
    payload = json.dumps({"ts": int(time.time()), **event}, default=str)
    try:
        await helpers_redis.redis.publish(channel, payload)
    except Exception:
        logger.exception("publish_event failed")


# ---------------- Workflow file loader ----------------
def load_workflow_from_file(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        wf = json.load(f)
    # build helper maps
    nodes = {n["name"]: n for n in wf.get("nodes", [])}
    # parse connections: workflow.json format uses connections array of objects with "main" arrays etc.
    conn_map: Dict[str, List[str]] = {}
    for conn in wf.get("connections", []):
        main = conn.get("main", [])
        for group in main:
            for edge in group:
                src = edge.get("sourceNode")
                tgt = edge.get("targetNode")
                # append mapping
                conn_map.setdefault(src, []).append(tgt)
        # ignore sub connections for now or store separately if needed
    # precompute reverse mapping (target -> list of sources)
    rev = {}
    for s, tgts in conn_map.items():
        for t in tgts:
            rev.setdefault(t, []).append(s)
    return {
        "raw": wf,
        "nodes": nodes,
        "connections": conn_map,
        "sources_by_target": rev,
    }


# ---------------- Enqueue helper ----------------
async def enqueue_job(
    instance_id: str,
    node_name: str,
    payload: Dict[str, Any],
    node_by_name: Optional[Dict[str, Any]] = None,
    connections_map: Optional[Dict[str, List[str]]] = None,
    sources_by_target: Optional[Dict[str, List[str]]] = None,
    exec_id: Optional[str] = None,
    workflow_id: Optional[str] = None,
):
    if exec_id is None:
        exec_id = str(uuid.uuid4())
    job = {
        "job_id": str(uuid.uuid4()),
        "instance_id": instance_id,
        "node_name": node_name,
        "payload": payload or {},
        "node_by_name": node_by_name,
        "connections_map": connections_map,
        "sources_by_target": sources_by_target,
        "workflow_id": workflow_id,
        "exec_id": exec_id,
        "created_at": int(time.time()),
    }
    # ensure task meta exists
    await init_task_meta(instance_id, job["job_id"], node_name, payload, exec_id)
    await helpers_redis.redis.lpush(MAIN_QUEUE, json.dumps(job))
    logger.info("Enqueued job %s -> %s (exec_id=%s)", job["job_id"], node_name, exec_id)


# ---------------- Decide next nodes based on workflow def ----------------
async def decide_and_enqueue_next(
    instance_id: str,
    node_name: str,
    job: Dict[str, Any],
    payload: Dict[str, Any],
    result: Dict[str, Any],
):
    """
    - If handler returned 'chosen' -> enqueue that node
    - If handler returned 'children' -> fan-out: enqueue child jobs (node_name.child.N)
    - Else: use CONNECTIONS_MAP to find downstream nodes and enqueue them.
    - We propagate result into next payload as 'prev_result'.
    """
    node_by_name = job.get("node_by_name")
    connections_map = job.get("connections_map")
    sources_by_target = job.get("sources_by_target")
    workflow_id = job.get("workflow_id") or None
    downstreams = connections_map.get(node_name, [])
    logger.info(
        f"Downstreams: {downstreams} for job {job.get('job_id')}: node {node_name}"
    )
    # handler-level hints
    if "chosen" in result and result.get("chosen"):
        chosen = result["chosen"]
        # for if-node: pass along the prev_result
        passed_result = result.get("passed_result", None)
        await enqueue_job(
            instance_id,
            chosen,
            {
                "from_node": node_name,
                "prev_result": passed_result,
                "item_id": payload.get("item_id") or None,
            },
            node_by_name=node_by_name,
            connections_map=connections_map,
            sources_by_target=sources_by_target,
            workflow_id=workflow_id,
        )
        return

    if "children" in result and isinstance(result["children"], list):
        children = result["children"]
        for idx, cp in enumerate(children):
            # print(f"Enqueuing child {idx} for node {node_name} with payload: {cp}")
            # determine downstream target: assume workflow splits to parallel ai nodes (in example, SplitInBatches fans to two ai nodes)
            # For generic testing, we will look for configured downstreams of current node
            downstreams = connections_map.get(node_name, [])
            item_id = str(uuid.uuid4())  # unique item_id per child
            for target in downstreams:
                await enqueue_job(
                    instance_id,
                    target,
                    {
                        "from_node": node_name,
                        "prev_result": cp,
                        "item_id": item_id,
                    },
                    node_by_name=node_by_name,
                    connections_map=connections_map,
                    sources_by_target=sources_by_target,
                    workflow_id=workflow_id,
                )
        return

    # default: use connections map
    for tgt in downstreams:
        await enqueue_job(
            instance_id,
            tgt,
            {
                "from_node": node_name,
                "prev_result": result,
                "item_id": payload.get("item_id") or None,
            },
            node_by_name=node_by_name,
            connections_map=connections_map,
            sources_by_target=sources_by_target,
            workflow_id=workflow_id,
        )


# ---------------- Failure handling ----------------
async def handle_failure_and_retry(
    instance_id: str, node_name: str, job: Dict[str, Any], error: Exception
):
    logger.exception(
        "Task failed instance=%s node=%s error=%s", instance_id, node_name, error
    )
    attempts = await increment_attempts(instance_id, node_name)
    max_attempts = int(
        (
            await helpers_redis.redis.hget(
                task_meta_key(instance_id, node_name), "max_attempts"
            )
        )
        or 3
    )
    # schedule retry or DLQ
    if attempts < max_attempts:
        backoff = compute_backoff(attempts)
        ready_at = time.time() + backoff
        job["exec_id"] = str(uuid.uuid4())
        await helpers_redis.redis.zadd(DELAYED_ZSET, {json.dumps(job): ready_at})
        await publish_event(
            instance_id,
            {
                "type": "task_retry",
                "node": node_name,
                "attempts": attempts,
                "backoff": backoff,
            },
        )
        logger.info(
            "Scheduled retry for %s.%s after %.1fs (attempt %d/%d)",
            instance_id,
            node_name,
            backoff,
            attempts,
            max_attempts,
        )
    else:
        await set_task_failed(instance_id, node_name, job.get("exec_id"), str(error))
        await helpers_redis.redis.lpush(DLQ, json.dumps(job))
        await publish_event(
            instance_id,
            {"type": "task_failed", "node": node_name, "attempts": attempts},
        )
        logger.warning(
            "Moved to DLQ %s.%s after %d attempts", instance_id, node_name, attempts
        )


# Precompute reverse mapping (target -> list of sources)
# def build_sources_by_target(conn_map):
#     rev = {}
#     for s, tgts in conn_map.items():
#         for t in tgts:
#             rev.setdefault(t, []).append(s)
#     return rev


# ---------------- Core: handle_job ----------------
async def handle_job_raw(raw: str):
    job = json.loads(raw)
    job_id = job.get("job_id")
    instance_id = job.get("instance_id")
    node_name = job.get("node_name")
    exec_id = job.get("exec_id") or str(uuid.uuid4())
    node_by_name = job.get("node_by_name")
    sources_by_target = job.get("sources_by_target")
    workflow_id = job.get("workflow_id") or None

    # Claim attempt via Redis SET NX
    claimed = await claim_task_redis(instance_id, job_id, node_name, exec_id, ttl=300)
    if not claimed:
        # Another worker is executing this node for the same instance right now.
        # Instead of dropping the job (it was already popped from the queue), requeue it
        # so it can be retried once the claim is released/expired.
        logger.info("Claim failed for %s.%s; requeueing job", instance_id, node_name)
        try:
            await helpers_redis.redis.lpush(MAIN_QUEUE, raw)
        except Exception:
            logger.exception(
                "Failed to requeue job after claim failure for %s.%s",
                instance_id,
                node_name,
            )
        return

    # At this point we've successfully claimed the task using exec_id.
    # Ensure the task meta reflects the exec_id that is actually running so
    # subsequent set_task_success/set_task_failed compare against the same id.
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

    # Ensure metadata exists (init if needed)
    # await init_task_meta(instance_id, node_name, job.get("payload", {}), exec_id)
    # set the exec_id in meta
    # await helpers_redis.redis.hset(
    #     task_meta_key(instance_id, node_name), "exec_id", exec_id
    # )
    # await helpers_redis.redis.hset(
    #     task_meta_key(instance_id, node_name), "status", "running"
    # )
    # await publish_event(instance_id, {"type": "task_started", "node": node_name})

    # Acquire concurrency slot
    async with sema:
        start_ts = time.time()
        try:
            # decide handler based on workflow definition if node exists; else fallback heuristics
            node_def = node_by_name.get(node_name)
            payload = job.get("payload", {}) or {}
            # print("Payload for job:", payload)
            # ensure each job has an item_id to group partials for merges
            # prefer explicit payload.item_id, else use job.job_id, else exec_id

            # merge node parameters into payload for handler usage
            if node_def:
                params = node_def.get("parameters", {}) or {}
                input_schema = node_def.get("inputSchema", {}) or {}
                output_schema = node_def.get("outputSchema", {}) or {}
                # if parameters specify url/method/prompt etc, merge if not present
                for k, v in params.items():
                    payload.setdefault(k, v)
                payload["inputSchema"] = input_schema
                payload["outputSchema"] = output_schema
                ntype = node_def.get("type")
                subtype = node_def.get("subtype")
            else:
                return

            # select handler
            if ntype == "ai-processing":
                coro = handler_callapi({"payload": payload, "subtype": subtype})
            elif ntype == "data-transform":
                coro = handler_datatransform(
                    {
                        "payload": payload,
                        "subtype": subtype,
                        "instance_id": instance_id,
                        "node_name": node_name,
                        "sources_by_target": sources_by_target,
                    }
                )
            elif ntype == "control" and subtype == "if":
                coro = handler_if({"payload": payload})
            elif ntype == "output" and subtype == "mail-writer":
                coro = handler_email({"payload": payload, "job_id": job_id})
            elif node_name == "EndNode":
                # special end node handler: just return prev_result
                coro = asyncio.sleep(0, result=payload.get("prev_result", {}))
            else:
                # default
                coro = handler_trigger({"payload": payload})

            timeout = float(payload.get("timeout", DEFAULT_TASK_TIMEOUT))
            result = await asyncio.wait_for(coro, timeout=timeout)
            end_ts = time.time()
            duration = float(end_ts - start_ts)
            logger.info(
                f"Result node {node_name} (instance_id: {instance_id}, job: {job_id}): {result}",
            )
            await set_task_success(
                instance_id, job_id, node_name, exec_id, result, duration, workflow_id
            )
            is_merge_node = ntype == "data-transform" and subtype == "merge"
            if (is_merge_node and result is not None) or not is_merge_node:
                await decide_and_enqueue_next(
                    instance_id, node_name, job, payload, result
                )
            # success: store meta, publish, enqueue next(s)
            # await publish_event(
            #     instance_id,
            #     {"type": "task_success", "node": node_name, "result": result},
            # )

        except asyncio.TimeoutError:
            end_ts = time.time()
            logger.error(
                "Task timeout after %.1fs for %s.%s.%s",
                float(end_ts - start_ts),
                instance_id,
                job_id,
                node_name,
            )
            return
        except Exception as e:
            end_ts = time.time()
            logger.error(
                "Task error after %.1fs for %s.%s.%s: %s",
                float(end_ts - start_ts),
                instance_id,
                job_id,
                node_name,
                str(e),
            )
            return
        finally:
            # release claim (allow potential re-claim if retry scheduled)
            await release_claim(instance_id, job_id, node_name)


# ---------------- Delayed scheduler ----------------
async def delayed_scheduler():
    logger.info("Delayed scheduler started")
    while not SHUTDOWN:
        try:
            now = time.time()
            members = await helpers_redis.redis.zrangebyscore(
                DELAYED_ZSET, min=-1, max=now, start=0, num=50
            )
            if members:
                # remove & move to main queue
                pipe = helpers_redis.redis.pipeline()
                for m in members:
                    pipe.zrem(DELAYED_ZSET, m)
                await pipe.execute()
                for m in members:
                    await helpers_redis.redis.lpush(MAIN_QUEUE, m)
                logger.info("Moved %d delayed jobs -> main queue", len(members))
            await asyncio.sleep(DELAYED_CHECK_INTERVAL)
        except Exception:
            logger.exception("Delayed scheduler error")
            await asyncio.sleep(DELAYED_CHECK_INTERVAL)


# ---------------- Main loop ----------------
async def main_loop():
    logger.info("Worker starting main loop")
    # load workflow file (already loaded at startup but safe to ensure)
    # start delayed scheduler
    # sched = asyncio.create_task(delayed_scheduler())
    try:
        while not SHUTDOWN:
            try:
                res = await helpers_redis.redis.brpop(MAIN_QUEUE, timeout=BRPOP_TIMEOUT)
                if not res:
                    continue
                _, raw = res
                job = json.loads(raw)
                workflow_id = job.get("workflow_id") or None
                is_trigger_job = job.get("is_trigger_job") or False
                # if trigger job with workflow_id, load workflow from database
                if workflow_id and is_trigger_job:
                    # load workflow from database if different from current
                    # load workflow from database
                    # assume we have a database client available as `database_client`
                    wf_bundle = load_workflow_from_database(workflow_id)
                    workflow_def = wf_bundle["raw"]
                    node_by_name = wf_bundle["nodes"]
                    connections_map = wf_bundle["connections"]
                    sources_by_target = wf_bundle["sources_by_target"]
                    job["workflow_def"] = workflow_def
                    job["node_by_name"] = node_by_name
                    job["connections_map"] = connections_map
                    job["sources_by_target"] = sources_by_target
                    job["is_trigger_job"] = False  # avoid re-loading
                    logger.info(
                        "Loaded workflow '%s' with %d nodes",
                        workflow_def.get("name"),
                        len(node_by_name),
                    )
                    # convert back to raw
                    raw = json.dumps(job)
                # spawn job handler (semaphore inside to limit concurrency)
                asyncio.create_task(handle_job_raw(raw))
            except Exception:
                logger.exception("Error popping job")
                await asyncio.sleep(1)
    finally:
        # sched.cancel()
        logger.info("Worker main loop stopped")


# ---------------- Setup & run ----------------
# def load_and_prepare():
#     global WORKFLOW_DEF, NODE_BY_NAME, CONNECTIONS_MAP, SOURCES_BY_TARGET
#     logger.info("Loading workflow from %s", WORKFLOW_FILE)
#     wf_bundle = load_workflow_from_file(WORKFLOW_FILE)
#     WORKFLOW_DEF = wf_bundle["raw"]
#     NODE_BY_NAME = wf_bundle["nodes"]
#     CONNECTIONS_MAP = wf_bundle["connections"]
#     SOURCES_BY_TARGET = wf_bundle["sources_by_target"]
#     logger.info(
#         "Loaded workflow '%s' with %d nodes",
#         WORKFLOW_DEF.get("name"),
#         len(NODE_BY_NAME),
#     )


def _signal_handler():
    global SHUTDOWN
    SHUTDOWN = True
    logger.info("Shutdown signal received")


def run():
    # load_and_prepare()
    init_redis()

    # Đăng ký signal xử lý bằng signal.signal (portable, works on Windows)
    signal.signal(signal.SIGTERM, lambda *_: _signal_handler())
    signal.signal(signal.SIGINT, lambda *_: _signal_handler())

    try:
        # asyncio.run sẽ tạo loop nội bộ và chạy main_loop()
        # và các biến global có bị chia sẻ giữa các workflow khác nhau không?
        # câu trả lời: có, vì chúng ta chỉ có một tiến trình worker duy nhất
        asyncio.run(main_loop())
    finally:
        logger.info("Worker exiting")
        # đóng redis nếu cần (async => run synchronous close)
        if helpers_redis.redis:
            # redis.close() returns coroutine on aioredis; run it
            try:
                asyncio.run(helpers_redis.redis.close())
            except Exception:
                # nếu already closed or cannot run nested asyncio.run, ignore
                pass


if __name__ == "__main__":
    run()
