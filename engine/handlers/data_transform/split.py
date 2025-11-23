from typing import Any, Dict

from engine.helpers.logger import logger


async def handler_datatransform_split(job: Dict[str, Any]) -> Dict[str, Any]:
    job_id = job.get("job_id", "unknown")
    logger.info(f"Handler DataTransform Split invoked (job id {job_id})")
    payload = job.get("payload", {}) or {}
    arr = payload.get("prev_result") or []
    return {"children": arr}
