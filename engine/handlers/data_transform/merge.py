from typing import Any, Dict

from engine.helpers.logger import logger
from engine.helpers.redis import store_partial_for_item, try_merge_item


async def handler_datatransform_merge(job: Dict[str, Any]) -> Dict[str, Any]:
    job_id = job.get("job_id", "unknown")
    instance_id = job.get("instance_id")
    node_name = job.get("node_name")
    wf_context = job.get("wf_context", {}) or {}
    item_id = job.get("item_id") or None
    payload = job.get("payload", {}) or {}
    from_node = payload.get("from_node")
    prev_result = payload.get("prev_result") or {}
    sources_by_target = wf_context.get("sources_by_target", {}) or {}
    # Determine an item id to group partials: prefer payload.item_id then result.item_id then exec_id
    logger.info(
        "Handler DataTransform Merge invoked for job %s, item %s", job_id, item_id
    )

    # use redis helper that stores partial per item/source
    await store_partial_for_item(
        instance_id, node_name, item_id, from_node, prev_result
    )
    result = await try_merge_item(instance_id, node_name, item_id, sources_by_target)
    return result
