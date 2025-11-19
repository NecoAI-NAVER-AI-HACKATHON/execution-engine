#!/usr/bin/env python3
"""
trigger_simulator.py

Script giả lập trigger cho workflow engine dựa trên workflow JSON.
- Không dùng FastAPI.
- Kết nối Redis và push job vào queue:main theo định dạng worker mong đợi.

Usage examples:
  # giả lập upload file (chỉ push 1 job FileUpload cho node tương ứng)
  python trigger_simulator.py --file ./sample.csv

  # chạy scheduler background (đọc params 'every' + 'unit' trong workflow.json)
  python trigger_simulator.py --run-scheduler

  # chỉ kích hoạt schedule nodes 1 lần rồi exit
  python trigger_simulator.py --once-schedule

  # kích hoạt 1 node tên cụ thể
  python trigger_simulator.py --trigger "FileUpload"
"""
import argparse
import asyncio
import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import redis.asyncio as aioredis

# ---------------- CONFIG ----------------
REDIS_DSN = os.getenv("REDIS_DSN", "redis://localhost:6379/0")
WORKFLOW_FILE_DEFAULT = os.getenv("WORKFLOW_FILE", "workflow.json")
MAIN_QUEUE = "queue:main"

logger = logging.getLogger("trigger_sim")
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)

# ---------------- Globals ----------------
redis: Optional[aioredis.Redis] = None
WORKFLOW_DEF: Dict[str, Any] = {}
NODE_BY_NAME: Dict[str, Dict[str, Any]] = {}
CONNECTIONS_MAP: Dict[str, List[str]] = {}
SHUTDOWN = False


# ---------------- Helpers ----------------
def load_workflow(path: str):
    global WORKFLOW_DEF, NODE_BY_NAME, CONNECTIONS_MAP
    if not os.path.exists(path):
        raise FileNotFoundError(f"Workflow file not found: {path}")
    with open(path, "r", encoding="utf-8") as f:
        wf = json.load(f)
    WORKFLOW_DEF = wf
    nodes = wf.get("nodes", [])
    NODE_BY_NAME = {n["name"]: n for n in nodes}
    # connections parsing (if your JSON uses connections array)
    conn_map: Dict[str, List[str]] = {}
    for c in wf.get("connections", []):
        main = c.get("main", [])
        for group in main:
            for edge in group:
                src = edge.get("sourceNode")
                tgt = edge.get("targetNode")
                if src and tgt:
                    conn_map.setdefault(src, []).append(tgt)
    CONNECTIONS_MAP = conn_map
    logger.info("Loaded workflow '%s' (%d nodes)", wf.get("name"), len(nodes))


def find_trigger_nodes() -> List[Dict[str, Any]]:
    """Tìm các node có tính chất trigger trong workflow."""
    out = []
    for name, node in NODE_BY_NAME.items():
        ntype = (node.get("type") or "").lower()
        subtype = (node.get("subtype") or "").lower()
        cat = (node.get("category") or "").lower()
        # heuristic: nếu 'trigger' trong type / category or subtype == file/schedule
        if (
            "trigger" in ntype
            or "trigger" in cat
            or subtype
            in ("fileupload", "file_upload", "file", "upload", "schedule", "cron")
        ):
            out.append(node)
    return out


async def connect_redis(dsn: str = REDIS_DSN):
    global redis
    redis = aioredis.from_url(dsn, encoding="utf-8", decode_responses=True)
    # quick ping
    try:
        await redis.ping()
        logger.info("Connected to Redis: %s", dsn)
    except Exception as e:
        logger.error("Failed connect to Redis: %s", e)
        raise


def make_job(
    instance_id: str,
    node_name: str,
    payload: Dict[str, Any],
    exec_id: Optional[str] = None,
) -> Dict[str, Any]:
    if exec_id is None:
        exec_id = str(uuid.uuid4())
    job = {
        "job_id": str(uuid.uuid4()),
        "instance_id": instance_id,
        "node_name": node_name,
        "payload": payload or {},
        "exec_id": exec_id,
        "created_at": int(time.time()),
    }
    return job


async def enqueue_job(instance_id: str, node_name: str, payload: Dict[str, Any]):
    job = make_job(instance_id, node_name, payload)
    await redis.lpush(MAIN_QUEUE, json.dumps(job))
    logger.info(
        "Enqueued job: instance=%s node=%s job_id=%s",
        instance_id,
        node_name,
        job["job_id"],
    )


# ---------------- Actions ----------------
async def trigger_fileupload_all(file_path: str):
    """Tìm tất cả trigger nodes file-upload và enqueue cho mỗi node một instance."""
    if not os.path.exists(file_path):
        raise FileNotFoundError(file_path)
    content = None
    try:
        with open(file_path, "rb") as f:
            raw = f.read()
            # store small preview only to payload for test
            content = raw.decode(errors="ignore")[:2000]
    except Exception:
        content = ""
    trigger_nodes = [
        n
        for n in find_trigger_nodes()
        if (n.get("subtype") or "").lower()
        in ("fileupload", "file_upload", "file", "upload")
        or "file" in (n.get("type") or "").lower()
    ]
    if not trigger_nodes:
        logger.warning("No file trigger nodes found in workflow.")
        return
    for node in trigger_nodes:
        instance_id = str(uuid.uuid4())
        payload = {
            "trigger": "FileUpload",
            "file_name": os.path.basename(file_path),
            "size": os.path.getsize(file_path),
            "preview": content,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await enqueue_job(instance_id, node["name"], payload)


async def trigger_node_manual(node_name: str):
    """Trigger 1 node tên cụ thể once."""
    # merge_node = "MergeData"
    # res = await redis.keys(
    #     f"merge:parts:f6f91d99-4847-4c26-ad35-d5a06ccff066:{merge_node}:*"
    # )
    # print(res)
    # return
    node = NODE_BY_NAME.get(node_name)
    if not node:
        logger.error("Node %s not found in workflow", node_name)
        return
    instance_id = str(uuid.uuid4())
    payload = {"trigger": "manual", "timestamp": datetime.now(timezone.utc).isoformat()}
    # Add node-specific parameters if exist
    if node.get("parameters"):
        payload.update(node["parameters"])
    await enqueue_job(instance_id, node_name, payload)


# ---------------- Simple scheduler loop ----------------
async def run_scheduler_once_and_exit():
    """Enqueue schedule nodes once (no loop)."""
    schedule_nodes = [
        n
        for n in find_trigger_nodes()
        if (n.get("subtype") or "").lower() in ("schedule", "cron", "timer")
    ]
    if not schedule_nodes:
        logger.warning("No schedule nodes found.")
    test_schedule_time = "2025-11-18T5:17:00Z"  # "year:month:dayThour:minute:secondZ"
    for node in schedule_nodes:
        instance_id = str(uuid.uuid4())
        payload = {
            "trigger": "Schedule",
            "started_at": test_schedule_time,
        }
        # copy schedule parameters if present
        if node.get("parameters"):
            payload["schedule_parameters"] = node["parameters"]
        await enqueue_job(instance_id, node["name"], payload)


async def run_scheduler_loop():
    """
    Loop đơn giản để enqueue schedule nodes theo parameters trong workflow JSON.
    Expected node.parameters example: { "every": 5, "unit": "minutes" }
    """
    schedule_nodes = [
        n
        for n in find_trigger_nodes()
        if (n.get("subtype") or "").lower() in ("schedule", "cron", "timer")
    ]
    if not schedule_nodes:
        logger.warning("No schedule nodes found.")
        return

    # Build schedule entries: node -> next_run_ts (epoch)
    entries = []
    now = time.time()
    for node in schedule_nodes:
        params = node.get("parameters", {}) or {}
        every = int(params.get("every", 5))
        unit = params.get("unit", "minutes")
        # compute interval seconds
        if unit.startswith("min"):
            interval = every * 60
        elif unit.startswith("hour"):
            interval = every * 3600
        elif unit.startswith("sec"):
            interval = every
        else:
            interval = every * 60
        entries.append(
            {"node": node, "interval": interval, "next": now + random.uniform(0, 1)}
        )  # random small jitter initial

    logger.info("Scheduler started for %d nodes", len(entries))
    try:
        while not SHUTDOWN:
            now = time.time()
            for e in entries:
                if now >= e["next"]:
                    node = e["node"]
                    instance_id = str(uuid.uuid4())
                    payload = {
                        "trigger": "Schedule",
                        "started_at": datetime.now(timezone.utc).isoformat(),
                        "params": node.get("parameters"),
                    }
                    await enqueue_job(instance_id, node["name"], payload)
                    # schedule next
                    e["next"] = now + e["interval"] + random.uniform(0, 1)
            # sleep small amount
            await asyncio.sleep(0.5)
    except asyncio.CancelledError:
        logger.info("Scheduler loop cancelled")
    except Exception:
        logger.exception("Scheduler loop error")
    finally:
        logger.info("Scheduler loop exiting")


# ---------------- Signal handling ----------------
def _signal_handler(sig, frame):
    global SHUTDOWN
    SHUTDOWN = True
    logger.info("Signal received, shutting down...")


# ---------------- Main ----------------
async def main(args):
    await connect_redis(REDIS_DSN)
    load_workflow(args.workflow)
    # register signal handler (works in main thread)
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    if args.file:
        await trigger_fileupload_all(args.file)
    if args.trigger:
        await trigger_node_manual(args.trigger)
    if args.once_schedule:
        await run_scheduler_once_and_exit()
    if args.run_scheduler:
        # run until Ctrl-C
        await run_scheduler_loop()

    # if none of the run modes specified, show info and exit
    if not (args.file or args.run_scheduler or args.once_schedule or args.trigger):
        print("No action specified. Use --help to see options.")
    # close redis
    if redis:
        await redis.aclose()


def parse_args():
    p = argparse.ArgumentParser(description="Workflow trigger simulator (Redis queue)")
    p.add_argument(
        "--workflow", "-w", default=WORKFLOW_FILE_DEFAULT, help="Path to workflow.json"
    )
    p.add_argument("--file", "-f", help="Simulate file upload (path to file)")
    p.add_argument(
        "--run-scheduler", action="store_true", help="Run schedule loop (keep running)"
    )
    p.add_argument(
        "--once-schedule",
        action="store_true",
        help="Trigger schedule nodes once then exit",
    )
    p.add_argument("--trigger", "-t", help="Trigger single node by name")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        asyncio.run(main(args))
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        sys.exit(0)
